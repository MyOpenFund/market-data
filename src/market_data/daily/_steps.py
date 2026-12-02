"""The daily run's building blocks: store reads, the members, the session plan and the verdict.

Private to ``daily.run``. Source codes always come from the adapters or the declarations, never
from a literal here.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.config import StoreConfig
from open_data_store.market.asof import sessions as _sessions
from open_data_store.market.membership import membership_intervals
from open_data_store.market.returns import resolve_actions, resolve_prices
from open_data_store.market.store import MarketInputs, load_market_inputs
from open_data_store.reader import Store
from open_data_store.sources import SourceInfo, published_sources

from market_data.archive import RawArchive
from market_data.daily.config import DailyConfig
from market_data.daily.evidence import massive_active_figis, massive_delistings, tiingo_absent
from market_data.daily.exceptions import to_recheck
from market_data.daily.publish import MARKET_TABLES, FingerprintCheck, fingerprint_mismatches
from market_data.daily.verdict import Verdict, classify_cells, decide, guards, quality_issues
from market_data.pipeline import DEFAULT_MIC

SYMBOL_SCHEME = "source_symbol"
_MEMBER_COLUMNS = ("instrument_id", "index_code", "valid_from", "valid_to")


class PreconditionError(RuntimeError):
    """The store is not ready for the nightly job (spec §6.1): exit 2, a plain message."""


# --- the store ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class StoreView:
    """What one read of the store gives the run (the store is closed again right after)."""

    published: dict[str, SourceInfo]
    inputs: MarketInputs
    fingerprints: FingerprintCheck

    @property
    def identifiers(self) -> pa.Table:
        return self.inputs.identifiers


def read_store(cfg: StoreConfig, as_of: datetime) -> StoreView:
    """One read of the store as known at ``as_of`` (identifiers latest), then closed: a file
    catalogue admits one process at a time, and the publisher runs between two reads."""
    with Store.open(cfg) as store:
        return StoreView(
            published=published_sources(store),
            inputs=load_market_inputs(store, as_of=as_of),
            fingerprints=fingerprint_mismatches(store),
        )


def mapping_rows(identifiers: pa.Table, code: str) -> pa.Table:
    """The ``source_symbol`` rows of ``code`` (``<code>:<symbol>``)."""
    return identifiers.filter(
        pc.and_(
            pc.equal(identifiers["source_code"], code),
            pc.and_(
                pc.equal(identifiers["id_scheme"], SYMBOL_SCHEME),
                pc.starts_with(identifiers["id_value"], f"{code}:"),
            ),
        )
    )


def check_preconditions(view: StoreView, daily_code: str) -> None:
    """Spec §6.1: the daily source declared and published, at least one published mapping row of
    it, every market contract approved in the catalogue."""
    if daily_code not in view.published:
        raise PreconditionError(
            f"source {daily_code!r} is not declared in the store: run the catch-up first "
            f"(`market-data declare --installed {daily_code} --write`, then publish)"
        )
    if not mapping_rows(view.identifiers, daily_code).num_rows:
        raise PreconditionError(
            f"no published {daily_code!r} mapping: run the catch-up first (one symbols fetch, "
            "a reviewed `market-data map --write`, published)"
        )
    if view.fingerprints.unapproved:
        raise PreconditionError(
            "market contracts without an approved version in the catalogue: "
            + ", ".join(view.fingerprints.unapproved)
            + " (approve them with the store's tooling first)"
        )


def file_codes(published: Mapping[str, SourceInfo]) -> list[str]:
    """The declared export-dated sources (``origin == "file"``), sorted."""
    return sorted(c for c, info in published.items() if info.origin == "file")


def derive_precedence(
    configured: Sequence[str], published: Mapping[str, SourceInfo], adapters: Sequence[str]
) -> tuple[str, ...]:
    """``configured`` when set; else the file sources (sorted), then ``adapters`` in order
    (``MOF_MARKET_ADAPTERS`` first, then the run's own adapters), each once."""
    if configured:
        return tuple(configured)
    return tuple(dict.fromkeys([*file_codes(published), *adapters]))


# --- sessions -----------------------------------------------------------------------------------


def priced_sessions(prices: pa.Table, codes: Sequence[str]) -> set[date]:
    """Sessions holding at least one price row of ``codes`` (any instrument)."""
    rows = prices.filter(pc.is_in(prices["source_code"], value_set=pa.array(list(codes))))
    return set(pc.unique(rows["valid_date"]).to_pylist())


def sessions_before(
    day: date, count: int, *, floor: date | None, mic: str = DEFAULT_MIC
) -> list[date]:
    """The ``count`` sessions of ``mic`` strictly before ``day``, none before ``floor``."""
    if count <= 0:
        return []
    start = day - timedelta(days=count * 2 + 10)
    days = [d for d in _sessions(mic, start, day)["session_date"].to_pylist() if d < day]
    if floor is not None:
        days = [d for d in days if d >= floor]
    return days[-count:]


def session_before(day: date, mic: str = DEFAULT_MIC) -> date:
    return sessions_before(day, 1, floor=None, mic=mic)[0]


def next_session(day: date, mic: str = DEFAULT_MIC) -> date:
    days = _sessions(mic, day + timedelta(days=1), day + timedelta(days=10))["session_date"]
    return days.to_pylist()[0]


# --- members ------------------------------------------------------------------------------------


def members(
    view: StoreView,
    config: DailyConfig,
    *,
    as_of: datetime,
    snapshot_precedence: Sequence[str],
    daily_code: str,
) -> pa.Table:
    """Membership intervals (``instrument_id``, ``index_code``, ``valid_from``, ``valid_to``) of
    the verdict's universe as known at ``as_of``: the recipe's ``membership_intervals`` of each
    checked index with the explicit snapshot precedence; ``all_mapped``: every instrument with a
    daily-source mapping window (``index_code`` null)."""
    inputs = view.inputs
    if config.verdict_universe == "all_mapped":
        rows = mapping_rows(view.identifiers, daily_code)
        return pa.table(
            {
                "instrument_id": rows["instrument_id"],
                "index_code": pa.nulls(rows.num_rows, pa.string()),
                "valid_from": rows["valid_date"],
                "valid_to": rows["valid_to"],
            }
        )
    parts = [
        membership_intervals(
            inputs.snapshots,
            inputs.identifiers,
            index_code=index,
            as_of=as_of,
            precedence=tuple(snapshot_precedence),
        ).select(list(_MEMBER_COLUMNS))
        for index in config.verdict_indices
    ]
    return pa.concat_tables(parts)


def member_counts(table: pa.Table, checked: Sequence[date]) -> dict[tuple[str, date], int]:
    """(index, session) -> members, for every checked index and session (zeros included)."""
    out: dict[tuple[str, date], int] = {}
    rows = table.to_pylist()
    for index in sorted({r["index_code"] for r in rows if r["index_code"] is not None}):
        mine = [r for r in rows if r["index_code"] == index]
        for day in checked:
            out[(index, day)] = len(
                {
                    r["instrument_id"]
                    for r in mine
                    if r["valid_from"] <= day and (r["valid_to"] is None or day < r["valid_to"])
                }
            )
    return out


def label_rows(identifiers: pa.Table, scheme: str, column: str) -> pa.Table:
    rows = identifiers.filter(pc.equal(identifiers["id_scheme"], scheme))
    return pa.table(
        {
            "instrument_id": rows["instrument_id"],
            column: rows["id_value"],
            "valid_date": rows["valid_date"],
            "valid_to": rows["valid_to"],
        }
    )


# --- the verdict --------------------------------------------------------------------------------


@dataclass(frozen=True)
class Context:
    """What every verdict of one run shares (the explicit orders and the evidence sources)."""

    config: DailyConfig
    as_of: datetime
    daily: Any  # the daily source's adapter (evidence read from its archived lists)
    fallback_code: str
    archive: RawArchive
    exceptions: pa.Table
    precedence: tuple[str, ...]
    snapshot_precedence: tuple[str, ...]
    junction_first: str | None  # the export-dated source a daily series follows, if any


@dataclass(frozen=True)
class Evaluation:
    verdict: Verdict
    compositions: dict[str, str]
    grace_exceeded: bool


def _between(table: pa.Table, column: str, lo: date, hi: date) -> pa.Table:
    day = table[column]
    return table.filter(pc.and_(pc.greater_equal(day, lo), pc.less_equal(day, hi)))


def evaluate(
    view: StoreView, ctx: Context, member_table: pa.Table, checked: Sequence[date]
) -> Evaluation:
    """The verdict (spec §6.3) over ``checked`` sessions, the inputs limited to those sessions
    (plus the one before, for the first move) and the members."""
    config, inputs, code = ctx.config, view.inputs, ctx.daily.source_code
    days = sorted(set(checked))
    published = priced_sessions(inputs.prices, [code])
    member_ids = set(member_table["instrument_id"].to_pylist())
    compositions = _compositions(inputs.snapshots, config.verdict_indices)
    if days:
        lo, hi = session_before(days[0]), days[-1]
        prices = resolve_prices(
            _between(inputs.prices, "valid_date", lo, hi),
            inputs.identifiers,
            as_of=ctx.as_of,
            precedence=ctx.precedence,
        )
        actions = resolve_actions(
            _between(inputs.actions, "valid_date", lo, hi),
            inputs.identifiers,
            as_of=ctx.as_of,
            precedence=ctx.precedence,
        )
    else:
        prices = resolve_prices(
            inputs.prices.slice(0, 0),
            inputs.identifiers,
            as_of=ctx.as_of,
            precedence=ctx.precedence,
        )
        actions = resolve_actions(
            inputs.actions.slice(0, 0),
            inputs.identifiers,
            as_of=ctx.as_of,
            precedence=ctx.precedence,
        )
    in_window = prices.filter(pc.is_in(prices["session_date"], pa.array(days, pa.date32())))
    cells = classify_cells(
        members=member_table.select(["instrument_id", "valid_from", "valid_to"]),
        prices=in_window,
        massive_mapped=inputs.identifiers,
        member_tickers=label_rows(inputs.identifiers, "ticker", "ticker"),
        member_figis=label_rows(inputs.identifiers, "composite_figi", "composite_figi"),
        active_figis=massive_active_figis(ctx.archive, ctx.daily),
        delistings=massive_delistings(ctx.archive, ctx.daily),
        tiingo_absent=tiingo_absent(ctx.archive, ctx.fallback_code),
        exceptions=ctx.exceptions,
        sessions=days,
        published_sessions=published,
        massive_code=code,
    )
    issues = quality_issues(
        prices,
        actions,
        member_ids,
        jump_threshold=config.jump_threshold,
        junction_max_gap=config.junction_max_gap,
        # no export-dated source: an empty code matches no row, so no junction is checked
        junction_sources=(ctx.junction_first or "", code),
    )
    fired: list[str] = []
    if config.verdict_universe == "indices":
        fired = guards(
            inputs.snapshots,
            config.verdict_indices,
            ctx.as_of.date(),
            config.max_snapshot_age_days,
            member_counts(member_table, days),
        )
    not_published = cells.filter(pc.equal(cells["cls"], "session_not_published"))
    waiting = set(not_published["session"].to_pylist())
    exceeded = any(
        sum(1 for p in published if p > s) >= config.publication_grace_sessions for s in waiting
    )
    recheck = to_recheck(ctx.exceptions, ctx.as_of.date()).num_rows
    verdict = decide(cells, issues, fired, recheck, exceeded)
    return Evaluation(verdict, compositions, exceeded)


def _compositions(snapshots: pa.Table, indices: Sequence[str]) -> dict[str, str]:
    out = {}
    for index in indices:
        newest = pc.max(snapshots.filter(pc.equal(snapshots["index_code"], index))["valid_date"])
        if newest.as_py() is not None:
            out[index] = newest.as_py().isoformat()
    return out


# --- landing and OpenFIGI -----------------------------------------------------------------------


def market_pending(landing: Path) -> int:
    """Market batches waiting in ``landing`` (as the publisher counts them)."""
    count = 0
    for table in MARKET_TABLES:
        directory = landing / table
        if directory.is_dir():
            count += sum(
                1 for p in directory.iterdir() if p.is_dir() and not p.name.startswith(".tmp-")
            )
    return count


class CappedFigi:
    """An OpenFIGI client asking at most ``max_jobs`` jobs a run: first the tickers that already
    have a published daily-source mapping (a present-time answer is what extends their window),
    then the others; the jobs not sent read as "no identifier found" (the series stays
    unresolved this night, as without OpenFIGI)."""

    NOT_ASKED = {"warning": "not asked this run (per-run cap)"}

    def __init__(self, client: Any, max_jobs: int, mapped: set[str]) -> None:
        self._client, self._max, self._mapped = client, max_jobs, mapped
        self.asked = 0

    def map(self, jobs: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        order = sorted(
            range(len(jobs)), key=lambda i: (jobs[i].get("idValue") not in self._mapped, i)
        )
        chosen = order[: max(0, self._max - self.asked)]
        answers = self._client.map([jobs[i] for i in chosen]) if chosen else []
        self.asked += len(chosen)
        out: list[dict[str, Any]] = [dict(self.NOT_ASKED) for _ in jobs]
        for i, answer in zip(chosen, answers, strict=True):
            out[i] = answer
        return out
