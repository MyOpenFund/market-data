"""The nightly job (spec §6.2): ``market-data daily [--write]`` and its ``--check``.

``run_daily(write=True)`` runs, in this order, each step's one-line summary kept for the report:

1. Preconditions (spec §6.1): the daily source declared, at least one published mapping row of
   it, every market contract approved. Then the exceptions file (a malformed one is an error
   before any write) and the explicit precedences (``derive_precedence``).
2. Leftover market batches of an interrupted run are published first (a dump before).
3. Sessions to do (from the store's prices), the members as known now, and the checked sessions:
   those plus the last ``gap_retry_sessions`` sessions before them, never before the first
   session priced inside the read window (none to do: the last ones up to the newest priced
   session, at least one).
4. The verdict on what is stored; the daily source: one grouped call per session to do, plus
   each retried session that holds a ``session_not_published`` member cell (non-ok, no
   daily-source price at all); its actions over ``[first fetched session - lookback, today +
   lookahead]``; both symbols lists when the older of the two lists' newest archived fetches is
   older than ``symbols_max_age_days`` (or a list has none).
5. Map (daily-source observations and spans only, the published identifiers as ``existing``,
   the reviewed manual mapping when ``DailyDeps.manual_mapping`` is set, OpenFIGI capped at
   ``openfigi_max_jobs`` jobs: a bounded share for members' unmapped tickers, then one rotated
   pool, ``CappedFigi``), only when this run fetched something.
   Then dump (once a run, before its first publish) and publish.
6. Build the daily source over the fetched sessions only, or over every checked session when the
   map changed the published daily-source mapping (a symbol mapped late: its archived sessions
   are built; identical rows are skipped by the publisher) (``max_batch_rows`` split); publish.
7. Verdict, first pass; the fallback source for the unexplained gaps (``plan_tiingo``, a
   request dropped when its symbol is already published for another instrument over
   overlapping dates, or when the newest active tickers list shows that the ticker is no longer
   the instrument's); its mapping rows (answered requests only) landed and published; build
   it over the requested sessions; publish.
8. Verdict, final pass (the fallback's absence proofs read again, the daily source's lists not);
   the price repairs checked against the store (``daily.repairs``: one overwritten, not readable,
   or a check that fails, ends the run ``degraded``);
   old dumps pruned (only after this run's dump); ntfy; the report.

Store reads are windowed (``_steps.read_window``: prices and actions dated from
``max_catchup_sessions + gap_retry_sessions + 2`` sessions back to today; the snapshots of the
checked indices; the identifiers latest) and done once per phase: the store is read again only
after a publish. A step whose outcome is ``error`` fails the run (``StepError``); the grace of an
empty session counts the later DUE sessions, published or not (a dead feed degrades).
A provider call that fails (``PROVIDER_ERRORS``: an HTTP error, a 429 or transport error after the
adapter's retries, an unusable answer, the fallback's own quota refusal; OpenFIGI through
``CappedFigi``) is recorded and the run goes on with what is archived: the run ends ``degraded``
with ``provider_error`` (spec D8). A refused key (``KEY_ERRORS``) stays an error. A session the
daily source refuses as not published yet (``MassiveNotPublishedError``: a 403 "today's data" on
Massive's current trade date) ends the run ``degraded`` with ``session_not_published``; it has no
price, so the next run asks it again.

With ``MOF_DAILY_COMPOSITIONS=wikipedia`` a step comes before all that (``daily.compositions``):
the index members read from Wikipedia, landed and published on their own, before the night takes
its clock. It checks the same preconditions, publishes the leftovers first, and shares the run's
dump. After step 5's publish the links of the index symbols are worked out again and published.
Its settings, and a store that has not approved its contracts, are refused before any request;
otherwise it never stops the run: Wikipedia's troubles are notes, with the reason
``composition_conflict`` once two pages have disagreed for more than
``MOF_COMPOSITIONS_CONFLICT_SESSIONS`` sessions, and a failure nobody expected (``STEP_FATAL``
apart: a publication that fails stays an error) leaves the published compositions in force and ends
the run ``degraded`` with ``composition_error``. Off (the default), nothing of it runs.

A dry run (``write=False``) stops before the first network call: it prints the plan (sessions,
requests, quota) and the verdict on what is stored, and writes nothing (no report file).
Any exception (the clock and closing the adapters included) ends the run as ``error``: a report
naming its type only, an urgent ntfy, exit 1. The report data is validated before the ntfy is
sent; invalid data turns the run into an error with a bare report. A report that cannot be
written after the ntfy sends a second, urgent ntfy (the error type only).
The publication is the only writer of the store; reports and ntfy happen once, at the end.
"""

from __future__ import annotations

import math
import os
import resource
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Set
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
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
from market_data.adapters.base import allowed_adapters
from market_data.adapters.massive import MassiveError, MassiveKeyError, MassiveNotPublishedError
from market_data.adapters.tiingo import TiingoError, TiingoKeyError
from market_data.archive import ARCHIVE_ENV, RawArchive
from market_data.compositions.pages import SOURCE as WIKIPEDIA
from market_data.compositions.pages import PageArchive, WikipediaClient, user_agent_from_env
from market_data.daily import _steps, compositions
from market_data.daily._check import check
from market_data.daily._steps import Context, PreconditionError, StoreView
from market_data.daily.config import OFF, ConfigError, DailyConfig
from market_data.daily.exceptions import ExceptionsFileError, load_exceptions
from market_data.daily.notify import ntfy_message, send_ntfy
from market_data.daily.publish import (
    DumpError,
    PublishError,
    Runner,
    _run_subprocess,
    dump_catalog,
    prune_dumps,
    publish_market,
)
from market_data.daily.repairs import RepairCheck, check_repairs, repair_line
from market_data.daily.report import validate_daily_report, write_daily_report
from market_data.daily.sessions import CatchupTooLargeError, last_priced_session, sessions_to_do
from market_data.daily.tiingo_gaps import (
    TiingoRequest,
    plan_tiingo,
    symbols_left_this_month,
    tiingo_identifier_rows,
    tiingo_symbol,
)
from market_data.reports import REPORTS_ENV
from market_data.resolve.mapping import MANUAL_MAPPING_ENV, load_manual_mapping

__all__ = ["DailyDeps", "DailyResult", "PreconditionError", "alert_error", "check", "run_daily"]

EXIT = {"ok": 0, "degraded": 3, "error": 1}
OPENFIGI_CALLS = "openfigi_jobs"  # the ``calls`` key of the OpenFIGI jobs sent
OPENFIGI = "openfigi"  # the OpenFIGI client's name in a provider-error note
PROVIDER_ERROR = "provider_error"  # reason: a provider call failed this run (spec D8)
NOT_PUBLISHED = "session_not_published"  # reason: the daily source refused a session as not yet
# published (Massive 403 "today's data" on its current trade date): asked again the next run
# A provider call that fails (an HTTP error, a 429 or a transport error still failing after the
# adapter's retries, an unusable answer) degrades the run; a refused key stays an error.
PROVIDER_ERRORS: tuple[type[Exception], ...] = (MassiveError, TiingoError)
KEY_ERRORS: tuple[type[Exception], ...] = (MassiveKeyError, TiingoKeyError)
COMPOSITION_ERROR = "composition_error"  # note and reason: the composition step failed
# What the composition step may end the run with; any other exception of it degrades the run.
STEP_FATAL: tuple[type[Exception], ...] = (
    ConfigError,
    PreconditionError,
    DumpError,
    PublishError,
)
_STORE_ENV_PREFIX = "OPEN_DATA_STORE_"  # the store's own variables (``StoreConfig.from_env``)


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
    manual_mapping: Path | None = None  # the reviewed manual mapping (None: the map runs without)
    # the Wikipedia client of the composition step (read only when the step is on)
    wikipedia: Callable[[], WikipediaClient] | None = None

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> DailyDeps:
        """Production deps: keys, paths and the store from the environment (names only in any
        error). The store's catalogue and data root come from ``StoreConfig.from_env``."""
        from market_data.resolve.openfigi import OpenFigiClient

        source = os.environ if env is None else env
        store = _store_config(env)
        paths = {}
        for var in (REPORTS_ENV, ARCHIVE_ENV):
            raw = source.get(var, "").strip()
            if not raw:
                raise ValueError(f"{var} is not set")
            paths[var] = Path(raw)
        state_dir = default_state_dir(source)
        manual = source.get(MANUAL_MAPPING_ENV, "").strip()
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
            manual_mapping=Path(manual) if manual else None,
            wikipedia=lambda: WikipediaClient(
                user_agent_from_env(source), archive=PageArchive(paths[ARCHIVE_ENV])
            ),
        )


@contextmanager
def _store_env(env: Mapping[str, str]) -> Iterator[None]:
    """``os.environ``'s store variables replaced by ``env``'s for the block (the store reads
    ``os.environ`` only), then restored."""
    saved = {k: v for k, v in os.environ.items() if k.startswith(_STORE_ENV_PREFIX)}
    try:
        for k in saved:
            del os.environ[k]
        os.environ.update({k: v for k, v in env.items() if k.startswith(_STORE_ENV_PREFIX)})
        yield
    finally:
        for k in [k for k in os.environ if k.startswith(_STORE_ENV_PREFIX)]:
            del os.environ[k]
        os.environ.update(saved)


def _store_config(env: Mapping[str, str] | None) -> StoreConfig:
    """``StoreConfig.from_env`` over ``env`` (the process environment when None)."""
    if env is None or env is os.environ:
        return StoreConfig.from_env()
    with _store_env(env):
        return StoreConfig.from_env()


class StepError(RuntimeError):
    """A pipeline step ended in ``error`` (its summary names the exception type only)."""


# exceptions whose message is written for the operator (no path, key or data): shown in full
_PLAIN = (PreconditionError, CatchupTooLargeError, ExceptionsFileError, ConfigError, StepError)


@dataclass(frozen=True)
class DailyResult:
    outcome: str  # ok | degraded | error
    exit_code: int  # 0 ok | 3 degraded | 1 error (the CLI maps 3 to 0 with --allow-degraded)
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
    provider_errors: set[str] = field(default_factory=set)  # <source>_<step> of failed calls
    not_published: set[date] = field(default_factory=set)  # sessions refused as not yet published
    members: compositions.CompositionStep | None = None  # the composition step (None: off)
    members_error: bool = False  # it failed somewhere: the run is degraded
    repairs: RepairCheck | None = None  # None: the run did not reach the check
    started: float = field(default_factory=time.monotonic)

    def call(self, key: str, n: int) -> None:
        self.calls[key] = self.calls.get(key, 0) + n

    def provider_error(self, source: str, step: str, error_type: str, line: str) -> None:
        """A failed provider call (spec D8): noted as ``provider_error_<source>_<step>``, its
        step ``line`` (counts and the exception type only) kept; the run goes on."""
        name = "".join(c if c.isalnum() else "_" for c in f"{source}_{step}")
        self.provider_errors.add(name)
        self.notes.add(f"{PROVIDER_ERROR}_{name}")
        self.steps.append(f"{line} error={error_type} reasons={PROVIDER_ERROR}")

    def session_not_published(self, source: str, session: date, line: str) -> None:
        """A session the daily source refused as not yet published: noted as
        ``<source>_not_published_<session>``; the run goes on and ends degraded."""
        self.not_published.add(session)
        self.notes.add(f"{source}_not_published_{session.isoformat().replace('-', '_')}")
        self.steps.append(f"{line} reasons={NOT_PUBLISHED}")

    def step(self, result: pipeline.StepResult) -> pipeline.StepResult:
        """Keep the step's line; a step whose outcome is ``error`` fails the run."""
        self.steps.append(result.line())
        if result.outcome == "error":
            raise StepError(f"{result.step} step failed ({result.summary.error})")
        return result

    def members_done(self, result: pipeline.StepResult) -> None:
        """The composition step's line, calls and notes: degraded, it does not degrade the run."""
        self.step(result)
        self.call(WIKIPEDIA, result.counts["requests"])
        assert self.members is not None
        self.notes |= self.members.notes()

    def members_failed(self, exc: Exception) -> None:
        """A failure of the composition step nobody expected (the exception type only): the run
        goes on with the compositions published so far, and ends degraded."""
        self.members_error = True
        self.notes.add(COMPOSITION_ERROR)
        self.steps.append(
            f"compositions: degraded source={WIKIPEDIA} error={type(exc).__name__} "
            f"reasons={COMPOSITION_ERROR}"
        )

    def check_repairs(self, deps: DailyDeps) -> None:
        """The price repairs against the store as it is now. A check that fails is said, with the
        exception type only, and never passes for a good one."""
        try:
            self.repairs = check_repairs(deps.store_config, deps.reports)
        except Exception as exc:  # noqa: BLE001 - the night's prices and verdict are kept
            self.repairs = RepairCheck(failed=type(exc).__name__)
        self.steps.append(self.repairs.step())

    def published(self, rep: PublishReport) -> None:
        self.publish["batches"] += len(rep.published)
        self.publish["rows"] += sum(int(p.get("rows", 0)) for p in rep.published)
        self.publish["skipped_duplicates"] += len(rep.skipped_duplicates)
        self.publish["skipped_rows"] += rep.skipped_rows
        for key, items in (("quarantined", rep.quarantined), ("errors", rep.errors)):
            if items:
                self.publish[key] = self.publish.get(key, 0) + len(items)
        # open-data-store 0.6.0: re-emitted rows that filled an added column (volume_exact) the
        # store kept NULL over a published row. An entry's rows are those that lost any of its
        # columns, so only the row total is exact. Report only: the outcome is unchanged.
        dropped = sum(int(d.get("rows", 0)) for d in getattr(rep, "dropped_enrichments", ()))
        if dropped:
            self.publish["dropped_enrichments"] = (
                self.publish.get("dropped_enrichments", 0) + dropped
            )
        self.foreign_pending = sum(rep.left_pending.values())


class _Publisher:
    """The run's publications: one dump, before the first."""

    def __init__(self, config: DailyConfig, deps: DailyDeps, rec: _Record) -> None:
        self.config, self.deps, self.rec = config, deps, rec
        self.tables = compositions.tables(config)
        self.dump: Path | None = None

    def pending(self) -> bool:
        return bool(_steps.market_pending(self.deps.store_config.landing, self.tables))

    def publish(self, now: datetime) -> bool:
        """Publish what waits; False: nothing did, nothing done."""
        cfg = self.deps.store_config
        if not self.pending():
            return False
        if self.dump is None:
            self.dump = dump_catalog(cfg, self.deps.backups, now, run=self.deps.run_cmd)
        try:
            rep = publish_market(
                cfg,
                retries=self.config.publish_lock_retries,
                wait_s=self.config.publish_lock_wait_s,
                sleep=self.deps.sleep,
                tables=self.tables,
            )
        except PublishError as exc:
            if exc.report is not None:
                self.rec.published(exc.report)  # counts only, never the report itself
            raise
        self.rec.published(rep)
        return True


@dataclass
class _Plan:
    to_do: list[date]
    checked: list[date]
    fetch: list[date]  # the daily-source sessions to ask (to do + retried)
    symbols_due: bool
    stored: _steps.Evaluation  # the verdict on what the store held before this run's fetches


class _Night:
    """One run's state: the clock, the adapters, the record, the publications."""

    def __init__(
        self,
        config: DailyConfig,
        deps: DailyDeps,
        now: datetime,
        run_id: str,
        rec: _Record,
        publisher: _Publisher,
    ) -> None:
        self.config, self.deps, self.now, self.run_id, self.rec = config, deps, now, run_id, rec
        self.cfg = deps.store_config
        self.publisher = publisher
        self.daily: Any = None
        self.fallback: Any = None
        self.window = _steps.read_window(config, now)
        self._view: StoreView | None = None  # re-read only after a publish changed the store
        self._evidence: _steps.Evidence | None = None  # re-read only after a fetch adds proofs

    # --- shared -----------------------------------------------------------------------------------

    def view(self) -> StoreView:
        if self._view is None:
            self._view = _steps.read_store(
                self.cfg, self.now, self.window, self.config.verdict_indices
            )
        return self._view

    def evidence(self, ctx: Context) -> _steps.Evidence:
        if self._evidence is None:
            self._evidence = _steps.read_evidence(ctx)
        return self._evidence

    def evaluate(self, ctx: Context, checked: list[date]) -> _steps.Evaluation:
        view = self.view()
        return _steps.evaluate(view, ctx, self.members(view, ctx), checked, self.evidence(ctx))

    def publish(self) -> None:
        """Dump once a run, then publish the market tables; nothing pending: nothing done."""
        if not self.publisher.pending():
            return
        try:
            self.publisher.publish(self.now)
        finally:
            self._view = None  # whatever happened, the store may have changed

    def fetch(self, adapter: Any, kind: str, symbols: list[str], start, end) -> dict[str, int]:
        """One fetch step; a provider failure (``PROVIDER_ERRORS``, never a refused key) is
        recorded and answers ``{}``: what the archive already holds is used (spec D8)."""
        try:
            return self._fetch(adapter, kind, symbols, start, end)
        except KEY_ERRORS:
            raise
        except MassiveNotPublishedError as exc:
            line = f"fetch: degraded source={adapter.source_code} kind={kind}"
            self.rec.session_not_published(adapter.source_code, exc.session, line)
            return {}
        except PROVIDER_ERRORS as exc:
            code = adapter.source_code
            line = f"fetch: degraded source={code} kind={kind}"
            self.rec.provider_error(code, kind, type(exc).__name__, line)
            return {}

    def _fetch(self, adapter: Any, kind: str, symbols: list[str], start, end) -> dict[str, int]:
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
        # Wikipedia last: an operator's own compositions win on their dates
        more = [] if self.rec.members is None else [WIKIPEDIA]
        snaps = _steps.derive_precedence(
            self.config.snapshot_precedence, view.published, [*adapters, *more]
        )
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
            junction_files=tuple(c for c in prices if c in files),
        )
        return view, ctx

    def members(self, view: StoreView, ctx: Context):
        exits = None
        if "catalog" in self.config.verdict_universe:
            proofs = self.evidence(ctx)
            exits = _steps.catalog_exits(
                view.identifiers, proofs.delistings, self.daily.source_code, proofs.active
            )
        return _steps.members(
            view,
            self.config,
            as_of=self.now,
            snapshot_precedence=ctx.snapshot_precedence,
            daily_code=self.daily.source_code,
            exits=exits,
        )

    def plan(self, view: StoreView, ctx: Context) -> _Plan:
        """Sessions to do, checked sessions, the daily-source sessions to ask (spec §6.2.2-3)."""
        config, code = self.config, self.daily.source_code
        codes = [*_steps.file_codes(view.published), code]
        prices = view.inputs.prices  # the read window only
        last = last_priced_session(prices, codes)
        if last is None:  # nothing priced in the window: more than the catch-up bound to do
            due = _steps.due_sessions(view.window[0], self.now, config.publication_delay)
            raise CatchupTooLargeError(len(due))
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
        checked = sorted({*retry, *to_do})
        stored = self.evaluate(ctx, checked)
        # a retried session is asked again only when it holds a member cell still waiting for
        # the daily source (non-ok, no daily-source price at all: session_not_published)
        gaps = stored.verdict.gaps
        waiting = set(
            gaps.filter(pc.equal(gaps["cls"], "session_not_published"))["session"].to_pylist()
        )
        return _Plan(
            to_do=to_do,
            checked=checked,
            fetch=sorted({*(waiting & set(retry)), *to_do}),
            symbols_due=_steps.symbols_due(
                self.deps.archive,
                self.daily,
                self.now,
                timedelta(days=config.symbols_max_age_days),
            ),
            stored=stored,
        )

    # --- the fallback source ----------------------------------------------------------------------

    def fallback_plan(self, view: StoreView, ctx: Context, gaps) -> list[TiingoRequest]:
        code = self.fallback.source_code
        state = self.deps.state_dir
        if state is None:
            self.rec.notes.add("tiingo_quota_persistence_off")
        month = self.now.astimezone(UTC).strftime("%Y-%m")
        if QuotaState(code, state).month_symbols(month) is None:
            self.rec.notes.add("tiingo_state_unreadable")
        plan = plan_tiingo(
            gaps,
            already_absent=self.evidence(ctx).absent,
            symbols_left_this_month=symbols_left_this_month(state, self.now),
            reserve=self.config.tiingo_monthly_reserve,
            max_symbols=self.config.tiingo_max_symbols_per_run,
        )
        active = self.evidence(ctx).active
        figis = _steps.composite_figis(view.identifiers) if plan.requests else {}
        requests = [
            r
            for r in plan.requests
            if not _published_elsewhere(view, code, r)
            and not _ticker_lost(r.symbol, figis.get(r.instrument_id, set()), active)
        ]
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
        if self.publisher.pending():  # an interrupted run's batches first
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
            self._evidence = None  # new lists: new delisting and aliveness proofs
            fetched = True
        remapped = False
        if fetched:
            before = _mapping_keys(view, code)
            self.map(view, ctx, plan.fetch)
            self.publish()
            view = self.view()
            if self.link_again(view):
                view = self.view()
            # a mapping that changed (a symbol mapped late) reaches back over the checked window:
            # its archived sessions are built too (identical re-landed rows are skipped at publish)
            remapped = _mapping_keys(view, code) != before
        if plan.fetch or remapped:
            sessions = (
                (plan.checked[0], plan.checked[-1]) if remapped else (plan.fetch[0], plan.fetch[-1])
            )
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
                    sessions=sessions,
                    actions_window=actions_window,
                    max_batch_rows=config.max_batch_rows,
                )
            )
            self.publish()
            view = self.view()
        first = self.evaluate(ctx, plan.checked)
        requests = self.fallback_plan(view, ctx, first.verdict.gaps)
        answered = [
            r
            for r in requests
            if self.fetch(self.fallback, "prices", [r.symbol], r.start, r.end).get("ok")
        ]
        if requests:  # the fallback's answers are absence proofs (the daily lists unchanged)
            self._evidence = _steps.refresh_absent(ctx, self.evidence(ctx))
        if not answered:
            return self.evaluate(ctx, plan.checked) if requests else first
        fcode = self.fallback.source_code
        rows = tiingo_identifier_rows(answered, self.deps.now(), fcode)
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
        return self.evaluate(ctx, plan.checked)

    def map(self, view: StoreView, ctx: Context, fetched: list[date]) -> None:
        code, archive = self.daily.source_code, self.deps.archive
        observations = pipeline.archive_observations(archive, self.daily)
        spans = (
            [pipeline.archive_spans(archive, self.daily)] if archive.symbols(code, "prices") else []
        )
        client = self.deps.openfigi() if self.config.openfigi_max_jobs > 0 else None
        capped = None
        if client is not None:
            mapped = {
                v.partition(":")[2]
                for v in _steps.mapping_rows(view.identifiers, code)["id_value"].to_pylist()
            }
            today = self.now.astimezone(UTC).date()
            members = _steps.member_tickers(view, self.members(view, ctx), today)
            if self.rec.members is not None:  # members too, and nothing says yet which instruments
                members |= self.rec.members.unresolved
            capped = _steps.CappedFigi(
                client,
                self.config.openfigi_max_jobs,
                members=members,
                mapped=mapped,
                priced=_steps.priced_in(spans, code, fetched),
                night=_steps.session_index(max(fetched) if fetched else today),
            )
        try:
            self.rec.step(
                pipeline.map_identifiers(
                    observations=[observations] if observations is not None else [],
                    spans=spans,
                    existing=view.identifiers,
                    manual=(
                        None
                        if self.deps.manual_mapping is None
                        else load_manual_mapping(self.deps.manual_mapping)
                    ),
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
            if capped.failed is not None:
                line = f"map: degraded {OPENFIGI}_jobs={capped.asked}"
                self.rec.provider_error(OPENFIGI, "map", capped.failed, line)

    def link_again(self, view: StoreView) -> bool:
        """The links of the index symbols after a map, published; False when none changes."""
        if self.rec.members is None:
            return False
        try:
            line = self.rec.members.link_again(view)
        except Exception as exc:  # noqa: BLE001 - the step never stops the run
            self.rec.members_failed(exc)
            return False
        if line is None:
            return False
        self.rec.steps.append(line)
        self.publish()
        return True

    def compare_compositions(self) -> None:
        """Notes how many members differ between the newest file composition and Wikipedia's."""
        if self.rec.members is None:
            return
        order, view = self.rec.precedence["snapshots"], self.view()
        try:
            found = compositions.differences(view, self.config, self.now, order)
        except Exception as exc:  # noqa: BLE001 - the step never stops the run
            self.rec.members_failed(exc)
            return
        self.rec.notes |= {f"composition_differs_{index}_{n}" for index, n in found.items()}

    def dry(self) -> tuple[_steps.Evaluation, str]:
        view, ctx = self.setup()
        plan = self.plan(view, ctx)
        ev = plan.stored
        requests = self.fallback_plan(view, ctx, ev.verdict.gaps)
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
        self.daily = self.fallback = None


def _mapping_keys(view: StoreView, code: str) -> set[tuple]:
    """The published daily-source mapping rows, as comparable keys."""
    rows = _steps.mapping_rows(view.identifiers, code)
    cols = ["instrument_id", "id_value", "valid_date", "valid_to"]
    return set(zip(*(rows[c].to_pylist() for c in cols), strict=True))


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


def _ticker_lost(symbol: str, figis: Set[str], active: Mapping[str, Set[str]] | None) -> bool:
    """The newest active list (``active``: ticker -> composite FIGIs) shows that ``symbol`` is no
    longer the ticker of the instrument whose composite FIGIs are ``figis``: it gives them to
    other tickers only (a rename). The fallback source would answer with another company's prices,
    or nothing. When the list does not carry ``figis`` at all, nothing is proved, even if it gives
    the symbol to another composite FIGI: the stored one can differ from Massive's for the same
    share (KVUE, 2026), and a reused ticker looks the same."""
    if not active or not figis:
        return False
    held = {tiingo_symbol(t) for t, listed in active.items() if listed & figis}
    return bool(held) and symbol not in held


def _message(exc: BaseException) -> str:
    """What may be said about an exception: the plain message of the job's own operator errors,
    else the type name only (a message may hold a path, a URL or data)."""
    name = type(exc).__name__
    return f"{name}: {exc}" if isinstance(exc, _PLAIN) else name


def run_daily(config: DailyConfig, deps: DailyDeps, *, write: bool) -> DailyResult:
    """The nightly run (see the module docstring); never raises."""
    rec = _Record()
    ev: _steps.Evaluation | None = None
    error: BaseException | None = None
    night: _Night | None = None
    dry: DailyResult | None = None
    run_id = pipeline.new_run_id("daily", datetime.now(UTC))
    try:
        now = deps.now()
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        run_id = pipeline.new_run_id("daily", now)
        publisher = _Publisher(config, deps, rec)
        if config.compositions != OFF:
            rec.members = compositions.CompositionStep(config, deps, run_id)  # refuses bad settings
            if write:
                started = now
                try:
                    rec.members_done(rec.members.run(lambda: publisher.publish(started)))
                except STEP_FATAL:
                    raise
                except Exception as exc:  # noqa: BLE001 - the step never stops the run
                    rec.members_failed(exc)
                now = deps.now()  # after what the step landed: the night sees it
        night = _Night(config, deps, now, run_id, rec, publisher)
        if not write:
            ev, plan_line = night.dry()
            rec.check_repairs(deps)
            ev = _with_run_reasons(ev, rec)
            outcome = ev.verdict.outcome
            reasons = ",".join(ev.verdict.reasons)
            line = f"daily: {outcome} (dry run) {plan_line} {rec.repairs.step()}" + (
                f" reasons={reasons}" if reasons else ""
            )
            dry = DailyResult(outcome, EXIT[outcome], (), line)
        else:
            ev = night.write()
            night.compare_compositions()
            rec.check_repairs(deps)
            ev = _with_run_reasons(ev, rec)
            if publisher.dump is not None:
                prune_dumps(deps.backups, config.dump_retention_days, now)
    except Exception as exc:  # noqa: BLE001 - doctrine: every failure ends in an error report
        error = exc
    finally:
        if night is not None:
            try:
                night.close()
            except Exception as exc:  # noqa: BLE001 - a failed close is a run error too
                error = error or exc
    if not write:  # a failing close is an error too: never lost behind a dry run's result
        if error is not None:
            return DailyResult(
                "error", EXIT["error"], (), f"daily: error (dry run) {_message(error)}"
            )
        assert dry is not None
        return dry
    return _finish(config, deps, rec, run_id, ev, error)


def _with_run_reasons(ev: _steps.Evaluation, rec: _Record) -> _steps.Evaluation:
    """The final evaluation degraded by ``provider_error`` when a provider call failed, by
    ``session_not_published`` when the daily source refused a session as not yet published, by
    ``composition_conflict`` when an index has been in conflict for too long, by
    ``composition_error`` when the composition step failed, and by the reasons of the repair check
    (``repairs.REPAIR_REASONS``)."""
    added = {PROVIDER_ERROR} if rec.provider_errors else set()
    if rec.not_published:
        added.add(NOT_PUBLISHED)
    if rec.members is not None and rec.members.lasting_conflict:
        added.add(pipeline.COMPOSITION_CONFLICT)
    if rec.members_error:
        added.add(COMPOSITION_ERROR)
    if rec.repairs is not None:
        added |= rec.repairs.reasons()
    if not added:
        return ev
    reasons = tuple(sorted({*ev.verdict.reasons, *added}))
    return replace(ev, verdict=replace(ev.verdict, outcome="degraded", reasons=reasons))


def peak_rss_mib() -> int:
    """This process's peak resident set size, in MiB (``getrusage``: KiB on Linux, bytes on
    macOS)."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(peak / (1024 * 1024 if sys.platform == "darwin" else 1024))


def _run_stats(rec: _Record) -> dict[str, Any]:
    return {
        "seconds": round(max(time.monotonic() - rec.started, 0.0), 1),
        "peak_rss_mib": peak_rss_mib(),
    }


def _report_data(
    rec: _Record, ev: _steps.Evaluation | None, outcome: str, error_type: str | None
) -> dict[str, Any]:
    verdict = None if ev is None else ev.verdict
    gaps = [] if verdict is None else verdict.gaps.to_pylist()
    issues = [] if verdict is None else verdict.issues.to_pylist()
    members = None if rec.members is None else rec.members.report
    return {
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
        "ntfy": "off",  # replaced by the send's status
        "error": error_type,
        "precedence": rec.precedence,
        "fallback": rec.fallback,
        "notes": sorted(rec.notes),
        "steps": rec.steps,
        "issues": [{**i, "session": i["session"].isoformat()} for i in issues],
        "counts_by_session": {} if verdict is None else verdict.counts_by_session,
        "members_unresolved": 0 if verdict is None else verdict.unresolved,
        "run": _run_stats(rec),
        "composition_status": {} if members is None else dict(members.status),
        "composition_changes": (
            {} if members is None else {i: list(c) for i, c in members.changes.items()}
        ),
        "repairs": {} if rec.repairs is None else rec.repairs.report(),
    }


def _bare_report(rec: _Record, error_type: str) -> dict[str, Any]:
    """The error report of a run whose report data did not validate: the run's step lines,
    publish counts and sessions done when they validate on their own, nothing else."""
    kept = _Record(
        steps=list(rec.steps),
        publish=dict(rec.publish),
        sessions_done=list(rec.sessions_done),
        calls=dict(rec.calls),
        started=rec.started,
    )
    data = _report_data(kept, None, "error", error_type)
    try:
        validate_daily_report(data)
    except ValueError:
        data = _report_data(_Record(started=rec.started), None, "error", error_type)
    return data


def alert_error(url: str | None, error_type: str, *, client: httpx.Client | None = None) -> str:
    """A best-effort urgent ntfy naming the error type only (a failure outside the run's own
    report: the configuration, the job lock, the report write); never raises."""
    title, body, priority = ntfy_message("error", None, error_type, 0)
    return send_ntfy(url, title, body, priority, client=client)


def _finish(
    config: DailyConfig,
    deps: DailyDeps,
    rec: _Record,
    run_id: str,
    ev: _steps.Evaluation | None,
    error: BaseException | None,
) -> DailyResult:
    """The report data validated first (an invalid one turns the run into an error with a bare
    report), then ntfy, then the report written (it records the ntfy status)."""
    verdict = None if ev is None else ev.verdict
    outcome = "error" if error is not None or verdict is None else verdict.outcome
    data = _report_data(rec, ev, outcome, None if error is None else type(error).__name__)
    try:
        validate_daily_report(data)
    except ValueError as exc:  # never sent nor written as is: a bare error report instead
        error, outcome, ev, verdict = exc, "error", None, None
        data = _bare_report(rec, type(exc).__name__)
    error_type = None if error is None else type(error).__name__
    lines = [] if rec.members is None else rec.members.lines()
    if rec.repairs is not None:
        others = [*data["reasons"], *([error_type] if error_type else [])]
        lines = [*repair_line(rec.repairs, others, config.ntfy_max_names), *lines]
    title, body, priority = ntfy_message(outcome, verdict, error_type, config.ntfy_max_names, lines)
    data["ntfy"] = send_ntfy(config.ntfy_url, title, body, priority, client=deps.http)
    code = EXIT[outcome]
    parts = [f"daily: {outcome}", f"sessions_done={len(data['sessions_done'])}"]
    if data["calls"]:
        parts.append(f"calls={','.join(f'{k}:{v}' for k, v in data['calls'].items())}")
    if data["reasons"]:
        parts.append("reasons=" + ",".join(data["reasons"]))
    if error is not None:
        parts.append(f"error={_message(error)}")
    try:
        paths: tuple[Path, ...] = write_daily_report(deps.reports, run_id, data)
    except Exception as exc:  # noqa: BLE001 - the run's record is lost: say so, exit 1
        print(f"daily: report not written ({type(exc).__name__})", file=sys.stderr)
        paths, code = (), EXIT["error"]
        # the alert already sent did not know: a second, urgent one (the error type only)
        alert_error(config.ntfy_url, f"{type(exc).__name__} (report not written)", client=deps.http)
    parts.append(f"run={run_id}")
    return DailyResult(outcome, code, paths, " ".join(parts))
