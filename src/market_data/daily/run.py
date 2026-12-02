"""The nightly job (spec §6.2): ``market-data daily [--write]`` and its ``--check``.

``run_daily(write=True)`` runs, in this order, each step's one-line summary kept for the report:

1. Preconditions (spec §6.1): the daily source declared, at least one published mapping row of
   it, every market contract approved. Then the exceptions file (a malformed one is an error
   before any write) and the explicit precedences (``derive_precedence``).
2. Leftover market batches of an interrupted run are published first (a dump before).
3. Sessions to do (from the store's prices), the members as known now, and the checked sessions:
   those plus the last ``gap_retry_sessions`` sessions before them, never before the store's
   first priced session (none to do: the last ones up to the newest priced session, at least
   one).
4. The daily source: one grouped call per session to do, plus each checked session that holds a
   member and no daily-source price yet (its cells are ``session_not_published``); its actions
   over ``[first fetched session - lookback, today + lookahead]``; both symbols lists when the
   newest archived one is older than ``symbols_max_age_days`` (or there is none).
5. Map (daily-source observations and spans only, the published identifiers as ``existing``,
   OpenFIGI capped at ``openfigi_max_jobs`` jobs), only when this run fetched something. Then
   dump (once a run, before its first publish) and publish.
6. Build the daily source over the fetched sessions only (``max_batch_rows`` split); publish.
7. Verdict, first pass; the fallback source for the unexplained gaps (``plan_tiingo``, a
   request dropped when its symbol is already published for another instrument over
   overlapping dates); its mapping rows (answered requests only) landed and published; build
   it over the requested sessions; publish.
8. Verdict, final pass; old dumps pruned (only after this run's dump); ntfy; the report.

A dry run (``write=False``) stops before the first network call: it prints the plan (sessions,
requests, quota) and the verdict on what is stored, and writes nothing (no report file).
Any exception ends the run as ``error``: a report naming its type only, an urgent ntfy, exit 2.
The publication is the only writer of the store; reports and ntfy happen once, at the end.
"""

from __future__ import annotations

import math
import os
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pyarrow.compute as pc
from open_data_store.config import StoreConfig
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS
from open_data_store.publisher import PublishReport

from market_data import pipeline
from market_data.adapters import massive as _massive_module
from market_data.adapters import tiingo as _tiingo_module
from market_data.adapters._quota import QuotaState, default_state_dir
from market_data.adapters.base import WHOLE_MARKET_SYMBOL, allowed_adapters
from market_data.archive import ARCHIVE_ENV, RawArchive
from market_data.daily import _steps
from market_data.daily._check import check
from market_data.daily._steps import Context, PreconditionError, StoreView
from market_data.daily.config import ConfigError, DailyConfig
from market_data.daily.exceptions import ExceptionsFileError, load_exceptions
from market_data.daily.notify import ntfy_message, send_ntfy
from market_data.daily.publish import (
    PublishError,
    Runner,
    _run_subprocess,
    dump_catalog,
    prune_dumps,
    publish_market,
)
from market_data.daily.report import write_daily_report
from market_data.daily.sessions import CatchupTooLargeError, last_priced_session, sessions_to_do
from market_data.daily.tiingo_gaps import (
    TiingoRequest,
    plan_tiingo,
    symbols_left_this_month,
    tiingo_identifier_rows,
)
from market_data.reports import REPORTS_ENV
from market_data.resolve.mapping import load_manual_mapping

__all__ = ["DailyDeps", "DailyResult", "PreconditionError", "check", "run_daily"]

EXIT = {"ok": 0, "degraded": 1, "error": 2}
OPENFIGI_CALLS = "openfigi_jobs"  # the ``calls`` key of the OpenFIGI jobs sent
# exceptions whose message is written for the operator (no path, key or data): shown in full
_PLAIN = (PreconditionError, CatchupTooLargeError, ExceptionsFileError, ConfigError)


@dataclass
class DailyDeps:
    """Everything the run touches outside its arguments (injectable for tests)."""

    now: Callable[[], datetime]
    massive: Callable[[], Any]  # the daily source's adapter
    tiingo: Callable[[], Any]  # the fallback source's adapter
    openfigi: Callable[[], Any | None]
    store_config: StoreConfig
    archive: RawArchive
    reports: Path
    backups: Path
    state_dir: Path | None  # the fallback adapter's quota state (None: persistence off)
    run_cmd: Runner = _run_subprocess  # pg_dump
    sleep: Callable[[float], None] = time.sleep
    http: httpx.Client | None = None  # the ntfy client (None: one per send)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> DailyDeps:
        """Production deps: keys, paths and the store from the environment (names only in any
        error). The store's catalogue and data root come from ``StoreConfig.from_env``."""
        from market_data.resolve.openfigi import OpenFigiClient

        source = os.environ if env is None else env
        store = StoreConfig.from_env()
        paths = {}
        for var in (REPORTS_ENV, ARCHIVE_ENV):
            raw = source.get(var, "").strip()
            if not raw:
                raise ValueError(f"{var} is not set")
            paths[var] = Path(raw)
        state_dir = default_state_dir(source)
        return cls(
            now=lambda: datetime.now(UTC),
            massive=lambda: _massive_module.MassiveAdapter.from_env(source),
            tiingo=lambda: _tiingo_module.TiingoAdapter.from_env(source, state_dir=state_dir),
            openfigi=lambda: OpenFigiClient.from_env(source),
            store_config=store,
            archive=RawArchive(paths[ARCHIVE_ENV]),
            reports=paths[REPORTS_ENV],
            backups=store.data_root / "backups",
            state_dir=state_dir,
        )


@dataclass(frozen=True)
class DailyResult:
    outcome: str  # ok | degraded | error
    exit_code: int  # 0 | 1 | 2 (the CLI maps degraded to 0 with --allow-degraded)
    report_paths: tuple[Path, ...]
    line: str  # the one summary line the CLI prints


@dataclass
class _Record:
    """What the report says about the run, filled as the steps go."""

    calls: dict[str, int] = field(default_factory=dict)
    steps: list[str] = field(default_factory=list)
    publish: dict[str, int] = field(
        default_factory=lambda: dict.fromkeys(
            ("batches", "rows", "skipped_duplicates", "skipped_rows"), 0
        )
    )
    foreign_pending: int = 0
    notes: set[str] = field(default_factory=set)
    sessions_done: list[date] = field(default_factory=list)
    fallback: dict[str, int] = field(default_factory=dict)
    precedence: dict[str, list[str]] = field(
        default_factory=lambda: {"prices": [], "snapshots": []}
    )

    def call(self, key: str, n: int) -> None:
        self.calls[key] = self.calls.get(key, 0) + n

    def step(self, result: pipeline.StepResult) -> pipeline.StepResult:
        self.steps.append(result.line())
        return result

    def published(self, rep: PublishReport) -> None:
        self.publish["batches"] += len(rep.published)
        self.publish["rows"] += sum(int(p.get("rows", 0)) for p in rep.published)
        self.publish["skipped_duplicates"] += len(rep.skipped_duplicates)
        self.publish["skipped_rows"] += rep.skipped_rows
        for key, items in (("quarantined", rep.quarantined), ("errors", rep.errors)):
            if items:
                self.publish[key] = self.publish.get(key, 0) + len(items)
        self.foreign_pending = sum(rep.left_pending.values())


@dataclass
class _Plan:
    to_do: list
    checked: list
    fetch: list  # the daily-source sessions to ask (to do + retried)
    symbols_due: bool


class _Night:
    """One run's state: the clock, the adapters, the record, the dump."""

    def __init__(
        self, config: DailyConfig, deps: DailyDeps, now: datetime, run_id: str, rec: _Record
    ) -> None:
        self.config, self.deps, self.now, self.run_id, self.rec = config, deps, now, run_id, rec
        self.cfg = deps.store_config
        self.dump: Path | None = None
        self.daily: Any = None
        self.fallback: Any = None

    # --- shared -----------------------------------------------------------------------------------

    def view(self) -> StoreView:
        return _steps.read_store(self.cfg, self.now)

    def publish(self) -> None:
        """Dump once a run, then publish the market tables; nothing pending: nothing done."""
        if not _steps.market_pending(self.cfg.landing):
            return
        if self.dump is None:
            self.dump = dump_catalog(self.cfg, self.deps.backups, self.now, run=self.deps.run_cmd)
        try:
            rep = publish_market(
                self.cfg,
                retries=self.config.publish_lock_retries,
                wait_s=self.config.publish_lock_wait_s,
                sleep=self.deps.sleep,
            )
        except PublishError as exc:
            if exc.report is not None:
                self.rec.published(exc.report)  # counts only, never the report itself
            raise
        self.rec.published(rep)

    def fetch(self, adapter: Any, kind: str, symbols: list[str], start, end) -> dict[str, int]:
        step = self.rec.step(
            pipeline.fetch(
                adapter,
                kind,
                symbols,
                start,
                end,
                archive=self.deps.archive,
                run_id=self.run_id,
                started_at=self.now,
            )
        )
        self.rec.call(adapter.source_code, step.counts.get("fetches", 0))
        return dict(step.counts)

    # --- the plan ---------------------------------------------------------------------------------

    def setup(self) -> tuple[StoreView, Context]:
        self.daily = self.deps.massive()
        self.fallback = self.deps.tiingo()
        view = self.view()
        _steps.check_preconditions(view, self.daily.source_code)
        exceptions = load_exceptions(self.config.exceptions_path)
        adapters = [*allowed_adapters(), self.daily.source_code, self.fallback.source_code]
        prices = _steps.derive_precedence(self.config.price_precedence, view.published, adapters)
        snaps = _steps.derive_precedence(self.config.snapshot_precedence, view.published, adapters)
        self.rec.precedence = {"prices": list(prices), "snapshots": list(snaps)}
        files = set(_steps.file_codes(view.published))
        if view.fingerprints.differs:
            self.rec.notes.add("contract_fingerprint_differs")
        ctx = Context(
            config=self.config,
            as_of=self.now,
            daily=self.daily,
            fallback_code=self.fallback.source_code,
            archive=self.deps.archive,
            exceptions=exceptions,
            precedence=prices,
            snapshot_precedence=snaps,
            junction_first=next((c for c in prices if c in files), None),
        )
        return view, ctx

    def members(self, view: StoreView, ctx: Context):
        return _steps.members(
            view,
            self.config,
            as_of=self.now,
            snapshot_precedence=ctx.snapshot_precedence,
            daily_code=self.daily.source_code,
        )

    def plan(self, view: StoreView, ctx: Context) -> _Plan:
        config, code = self.config, self.daily.source_code
        codes = [*_steps.file_codes(view.published), code]
        prices = view.inputs.prices
        last = last_priced_session(prices, codes)
        if last is None:
            raise PreconditionError(
                f"no session priced by {codes} in the store: run the catch-up first"
            )
        to_do = sessions_to_do(
            last,
            self.now,
            publication_delay=config.publication_delay,
            max_catchup=config.max_catchup_sessions,
        )
        anchor = to_do[0] if to_do else last + timedelta(days=1)
        count = config.gap_retry_sessions if to_do else max(config.gap_retry_sessions, 1)
        floor = min(_steps.priced_sessions(prices, codes))
        retry = _steps.sessions_before(anchor, count, floor=floor)
        published = _steps.priced_sessions(prices, [code])
        intervals = self.members(view, ctx).to_pylist()
        held = [
            d
            for d in retry
            if d not in published
            and any(
                r["valid_from"] <= d and (r["valid_to"] is None or d < r["valid_to"])
                for r in intervals
            )
        ]
        return _Plan(
            to_do=to_do,
            checked=sorted({*retry, *to_do}),
            fetch=sorted({*held, *to_do}),
            symbols_due=self._symbols_due(),
        )

    def _symbols_due(self) -> bool:
        newest = max(
            (
                r.fetched_at
                for r in self.deps.archive.history(
                    self.daily.source_code, WHOLE_MARKET_SYMBOL, "symbols"
                )
                if r.status in ("ok", "empty")
            ),
            default=None,
        )
        return newest is None or self.now - newest > timedelta(
            days=self.config.symbols_max_age_days
        )

    # --- the fallback source ----------------------------------------------------------------------

    def fallback_plan(self, view: StoreView, gaps) -> list[TiingoRequest]:
        code = self.fallback.source_code
        state = self.deps.state_dir
        if state is None:
            self.rec.notes.add("tiingo_quota_persistence_off")
        month = self.now.astimezone(UTC).strftime("%Y-%m")
        if QuotaState(code, state).month_symbols(month) is None:
            self.rec.notes.add("tiingo_state_unreadable")
        plan = plan_tiingo(
            gaps,
            already_absent=_steps.tiingo_absent(self.deps.archive, code),
            symbols_left_this_month=symbols_left_this_month(state, self.now),
            reserve=self.config.tiingo_monthly_reserve,
            max_symbols=self.config.tiingo_max_symbols_per_run,
        )
        requests = [r for r in plan.requests if not _published_elsewhere(view, code, r)]
        conflicts = plan.skipped_conflict + len(plan.requests) - len(requests)
        if plan.skipped_budget:
            self.rec.notes.add("tiingo_budget")
        self.rec.fallback = {
            "requested": len(requests),
            "skipped_budget": plan.skipped_budget,
            "skipped_absent": plan.skipped_absent,
            "skipped_conflict": conflicts,
        }
        return requests

    # --- the night --------------------------------------------------------------------------------

    def write(self) -> _steps.Evaluation:
        config, deps = self.config, self.deps
        view, ctx = self.setup()
        code = self.daily.source_code
        if _steps.market_pending(self.cfg.landing):  # an interrupted run's batches first
            self.publish()
            view = self.view()
        plan = self.plan(view, ctx)
        for day in plan.fetch:
            if self.fetch(self.daily, "prices", [], day, day).get("ok"):
                self.rec.sessions_done.append(day)
        fetched = bool(plan.fetch)
        actions_window = None
        if plan.fetch:
            today = self.now.astimezone(UTC).date()
            actions_window = (
                plan.fetch[0] - timedelta(days=config.actions_lookback_days),
                today + timedelta(days=config.actions_lookahead_days),
            )
            self.fetch(self.daily, "actions", [], *actions_window)
        if plan.symbols_due:
            self.fetch(self.daily, "symbols", [], None, None)
            fetched = True
        if fetched:
            self.map(view)
            self.publish()
            view = self.view()
        if plan.fetch:
            self.rec.step(
                pipeline.build(
                    self.daily,
                    archive=deps.archive,
                    symbols=pipeline.mapped_symbols(view.identifiers, code),
                    run_id=self.run_id,
                    started_at=self.now,
                    write=True,
                    landing=self.cfg.landing,
                    published=view.published,
                    sessions=(plan.fetch[0], plan.fetch[-1]),
                    actions_window=actions_window,
                    max_batch_rows=config.max_batch_rows,
                )
            )
            self.publish()
            view = self.view()
        first = _steps.evaluate(view, ctx, self.members(view, ctx), plan.checked)
        requests = self.fallback_plan(view, first.verdict.gaps)
        answered = [
            r
            for r in requests
            if self.fetch(self.fallback, "prices", [r.symbol], r.start, r.end).get("ok")
        ]
        if not answered:
            return first
        fcode = self.fallback.source_code
        rows = tiingo_identifier_rows(answered, datetime.now(UTC), fcode)
        written = pipeline.land(
            [(INSTRUMENT_IDENTIFIERS, rows)],
            landing=self.cfg.landing,
            run_id=self.run_id,
            published=view.published,
        )
        self.rec.steps.append(f"land: ok source={fcode} identifiers={sum(written.values())}")
        self.publish()
        view = self.view()
        self.rec.step(
            pipeline.build(
                self.fallback,
                archive=deps.archive,
                symbols=sorted({r.symbol for r in answered}),
                run_id=self.run_id,
                started_at=self.now,
                write=True,
                landing=self.cfg.landing,
                published=view.published,
                sessions=(min(r.start for r in answered), max(r.end for r in answered)),
                max_batch_rows=config.max_batch_rows,
            )
        )
        self.publish()
        view = self.view()
        return _steps.evaluate(view, ctx, self.members(view, ctx), plan.checked)

    def map(self, view: StoreView) -> None:
        code, archive = self.daily.source_code, self.deps.archive
        observations = pipeline.archive_observations(archive, self.daily)
        spans = (
            [pipeline.archive_spans(archive, self.daily)] if archive.symbols(code, "prices") else []
        )
        client = self.deps.openfigi() if self.config.openfigi_max_jobs > 0 else None
        mapped = {
            v.partition(":")[2]
            for v in _steps.mapping_rows(view.identifiers, code)["id_value"].to_pylist()
        }
        capped = (
            None
            if client is None
            else _steps.CappedFigi(client, self.config.openfigi_max_jobs, mapped)
        )
        try:
            self.rec.step(
                pipeline.map_identifiers(
                    observations=[observations] if observations is not None else [],
                    spans=spans,
                    existing=view.identifiers,
                    manual=load_manual_mapping(),
                    figi_client=capped,
                    run_id=self.run_id,
                    started_at=self.now,
                    write=True,
                    landing=self.cfg.landing,
                    reports=self.deps.reports,
                    published=view.published,
                )
            )
        finally:
            if client is not None:
                client.close()
        if capped is not None:
            self.rec.call(OPENFIGI_CALLS, capped.asked)

    def dry(self) -> tuple[_steps.Evaluation, str]:
        view, ctx = self.setup()
        plan = self.plan(view, ctx)
        ev = _steps.evaluate(view, ctx, self.members(view, ctx), plan.checked)
        requests = self.fallback_plan(view, ev.verdict.gaps)
        daily = len(plan.fetch) + (2 if plan.fetch else 0) + (2 if plan.symbols_due else 0)
        seconds = math.ceil(daily * 60 / _massive_module.FREE_PLAN_RPM)
        line = (
            f"sessions={len(plan.to_do)} retried={len(plan.fetch) - len(plan.to_do)} "
            f"requests={self.daily.source_code}:{daily},{self.fallback.source_code}:{len(requests)}"
            f" (at least {daily} daily-source request(s) at {_massive_module.FREE_PLAN_RPM} a "
            f"minute: about {seconds} s, more when a list pages)"
        )
        return ev, line

    def close(self) -> None:
        for adapter in (self.daily, self.fallback):
            closer = getattr(adapter, "close", None)
            if callable(closer):
                closer()


def _published_elsewhere(view: StoreView, code: str, r: TiingoRequest) -> bool:
    """The request's symbol is already published for another instrument over overlapping dates
    (a cross-night conflict: one symbol never lands on two instruments for the same dates).
    Every published ``source_symbol`` row named ``<code>:<symbol>`` counts, whatever its
    ``source_code`` (reviewed ``manual`` rows included)."""
    ids = view.identifiers
    rows = ids.filter(pc.equal(ids["id_scheme"], _steps.SYMBOL_SCHEME)).to_pylist()
    end = r.end + timedelta(days=1)
    return any(
        row["id_value"] == f"{code}:{r.symbol}"
        and row["instrument_id"] != r.instrument_id
        and row["valid_date"] < end
        and (row["valid_to"] is None or r.start < row["valid_to"])
        for row in rows
    )


def _message(exc: BaseException) -> str:
    """What may be said about an exception: the plain message of the job's own operator errors,
    else the type name only (a message may hold a path, a URL or data)."""
    name = type(exc).__name__
    return f"{name}: {exc}" if isinstance(exc, _PLAIN) else name


def run_daily(config: DailyConfig, deps: DailyDeps, *, write: bool) -> DailyResult:
    """The nightly run (see the module docstring); never raises."""
    rec = _Record()
    now = deps.now()
    stamp = now if now.tzinfo is not None and now.utcoffset() is not None else datetime.now(UTC)
    run_id = pipeline.new_run_id("daily", stamp)
    night = _Night(config, deps, now, run_id, rec)
    ev: _steps.Evaluation | None = None
    error: BaseException | None = None
    try:
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        if not write:
            ev, plan_line = night.dry()
            outcome = ev.verdict.outcome
            reasons = ",".join(ev.verdict.reasons)
            line = f"daily: {outcome} (dry run) {plan_line}" + (
                f" reasons={reasons}" if reasons else ""
            )
            return DailyResult(outcome, EXIT[outcome], (), line)
        ev = night.write()
        if night.dump is not None:
            prune_dumps(deps.backups, config.dump_retention_days, now)
    except Exception as exc:  # noqa: BLE001 - doctrine: every failure ends in an error report
        error = exc
    finally:
        night.close()
    if error is not None and not write:
        return DailyResult("error", EXIT["error"], (), f"daily: error (dry run) {_message(error)}")
    return _finish(config, deps, rec, run_id, ev, error)


def _finish(
    config: DailyConfig,
    deps: DailyDeps,
    rec: _Record,
    run_id: str,
    ev: _steps.Evaluation | None,
    error: BaseException | None,
) -> DailyResult:
    """ntfy, then the report (it records the ntfy status), then the result."""
    verdict = None if ev is None else ev.verdict
    outcome = "error" if error is not None or verdict is None else verdict.outcome
    error_type = None if error is None else type(error).__name__
    title, body, priority = ntfy_message(outcome, verdict, error_type, config.ntfy_max_names)
    status = send_ntfy(config.ntfy_url, title, body, priority, client=deps.http)
    gaps = [] if verdict is None else verdict.gaps.to_pylist()
    data = {
        "outcome": outcome,
        "reasons": [] if verdict is None else list(verdict.reasons),
        "sessions_done": [d.isoformat() for d in rec.sessions_done],
        "calls": dict(sorted(rec.calls.items())),
        "compositions": {} if ev is None else ev.compositions,
        "counts": {} if verdict is None else dict(verdict.counts),
        "gaps": [{**g, "session": g["session"].isoformat()} for g in gaps],
        "to_recheck": 0 if verdict is None else verdict.to_recheck,
        "foreign_pending": rec.foreign_pending,
        "publish": dict(rec.publish),
        "ntfy": status,
        "error": error_type,
        "precedence": rec.precedence,
        "fallback": rec.fallback,
        "notes": sorted(rec.notes),
        "steps": rec.steps,
    }
    code = EXIT[outcome]
    parts = [f"daily: {outcome}", f"sessions_done={len(rec.sessions_done)}"]
    parts += (
        [f"calls={','.join(f'{k}:{v}' for k, v in data['calls'].items())}"] if rec.calls else []
    )
    if data["reasons"]:
        parts.append("reasons=" + ",".join(data["reasons"]))
    if error is not None:
        parts.append(f"error={_message(error)}")
    try:
        paths: tuple[Path, ...] = write_daily_report(deps.reports, run_id, data)
    except Exception as exc:  # noqa: BLE001 - the run's record is lost: say so, exit 2
        print(f"daily: report not written ({type(exc).__name__})", file=sys.stderr)
        paths, code = (), EXIT["error"]
    parts.append(f"run={run_id}")
    return DailyResult(outcome, code, paths, " ".join(parts))
