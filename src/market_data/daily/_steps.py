"""The daily run's building blocks: store reads, the members, the session plan and the verdict.

Private to ``daily.run``. Source codes always come from the adapters or the declarations, never
from a literal here.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.config import StoreConfig
from open_data_store.contracts.base import Contract
from open_data_store.contracts.standard.market import (
    CATALOG_MEMBERS,
    CORPORATE_ACTIONS,
    INDEX_SNAPSHOTS,
    INSTRUMENT_IDENTIFIERS,
    INSTRUMENT_PROFILES,
    PRICES,
)
from open_data_store.market.asof import sessions as _sessions
from open_data_store.market.catalog import catalog_intervals
from open_data_store.market.membership import membership_intervals, unresolved_members
from open_data_store.market.returns import resolve_actions, resolve_prices
from open_data_store.reader import Store
from open_data_store.reader.api import UnknownDataset
from open_data_store.sources import SourceInfo, published_sources

from market_data.adapters.base import WHOLE_MARKET_SYMBOL
from market_data.archive import RawArchive
from market_data.daily.config import DailyConfig
from market_data.daily.evidence import (
    ACTIVE_LIST,
    INACTIVE_LIST,
    massive_active_tickers,
    massive_delistings,
    tiingo_absent,
)
from market_data.daily.exceptions import to_recheck
from market_data.daily.publish import MARKET_TABLES, FingerprintCheck, fingerprint_mismatches
from market_data.daily.verdict import (
    Verdict,
    catalog_guard,
    classify_cells,
    decide,
    guards,
    quality_issues,
)
from market_data.pipeline import DEFAULT_MIC
from market_data.resolve.openfigi import OpenFigiError

SYMBOL_SCHEME = "source_symbol"
_MEMBER_COLUMNS = ("instrument_id", "index_code", "valid_from", "valid_to")
_MEMBER_TYPES = {
    "instrument_id": pa.string(),
    "index_code": pa.string(),
    "valid_from": pa.date32(),
    "valid_to": pa.date32(),
}


class PreconditionError(RuntimeError):
    """The store is not ready for the nightly job (spec §6.1): exit 1, a plain message."""


# --- the store ----------------------------------------------------------------------------------


_PUBLISHER_COLUMNS = ("entity_id", "batch_id")


@dataclass(frozen=True)
class Inputs:
    """The store rows one phase of the run reads: prices and actions of the read window only,
    the snapshots of the checked indices, the identifiers (latest). Contract schemas."""

    prices: pa.Table
    actions: pa.Table
    snapshots: pa.Table
    identifiers: pa.Table
    # read latest, like the identifiers (chantier 6)
    profiles: pa.Table = field(default_factory=INSTRUMENT_PROFILES.schema.empty_table)
    catalog_members: pa.Table = field(default_factory=CATALOG_MEMBERS.schema.empty_table)


@dataclass(frozen=True)
class StoreView:
    """What one read of the store gives the run (the store is closed again right after)."""

    published: dict[str, SourceInfo]
    inputs: Inputs
    fingerprints: FingerprintCheck
    window: tuple[date, date]

    @property
    def identifiers(self) -> pa.Table:
        return self.inputs.identifiers


def read_window(config: DailyConfig, as_of: datetime, mic: str = DEFAULT_MIC) -> tuple[date, date]:
    """The dates every price and action read of the run covers: from the session
    ``max_catchup_sessions + gap_retry_sessions + 2`` sessions, plus the sessions the
    publication delay can hold back, back to today. Every session the
    run can check (to do, retried, and the one before them for the first move) lies inside;
    no priced session inside means more than the catch-up bound to do."""
    today = as_of.astimezone(UTC).date()
    # sessions closed but still held back by the publication delay sit after the last due one
    held = math.ceil(config.publication_delay.total_seconds() / 86400) + 1
    count = config.max_catchup_sessions + config.gap_retry_sessions + 2 + held
    return sessions_before(today + timedelta(days=1), count, floor=None, mic=mic)[0], today


def _read(store: Store, contract: Contract, as_of: datetime, filters: dict | None) -> pa.Table:
    """``contract``'s rows as known at ``as_of`` (``filters`` inside the as-of window when on
    natural-key columns), in its schema; not published: empty."""
    try:
        published = store.is_published(contract.table_name)
    except UnknownDataset:
        published = False
    if not published:
        return contract.schema.empty_table()
    table = store.read_asof(contract.table_name, as_of, filters=filters)
    table = table.drop_columns([c for c in _PUBLISHER_COLUMNS if c in table.column_names])
    return conform_to_contract(table, contract)


def conform_to_contract(table: pa.Table, contract: Contract) -> pa.Table:
    """``table`` in ``contract``'s schema: a store published under an earlier MINOR lacks the
    nullable columns appended since (``prices.volume_basis``), which read as nulls; a missing
    required column is a ``ValueError`` naming it."""
    for col in contract.columns:
        if col.name not in table.column_names:
            if not col.nullable:
                raise ValueError(
                    f"{contract.table_name}: required column {col.name!r} is missing from the "
                    "published table"
                )
            table = table.append_column(
                pa.field(col.name, col.type, nullable=True), pa.nulls(table.num_rows, col.type)
            )
    return table.select(contract.schema.names).cast(contract.schema)


def read_store(
    cfg: StoreConfig,
    as_of: datetime,
    window: tuple[date, date],
    indices: Sequence[str],
) -> StoreView:
    """One read of the store, then closed (a file catalogue admits one process at a time, and the
    publisher runs between two reads): prices and actions dated in ``window`` only, the
    snapshots of ``indices``, the identifiers latest (as ``load_market_inputs`` reads them)."""
    lo, hi = window
    days = [lo + timedelta(days=i) for i in range((hi - lo).days + 1)]
    with Store.open(cfg) as store:
        inputs = Inputs(
            prices=_read(store, PRICES, as_of, {"valid_date": days}),
            actions=_read(store, CORPORATE_ACTIONS, as_of, {"valid_date": days}),
            snapshots=_read(
                store, INDEX_SNAPSHOTS, as_of, {"index_code": list(indices)} if indices else None
            ),
            identifiers=_read(store, INSTRUMENT_IDENTIFIERS, datetime.now(UTC), None),
            profiles=_read(store, INSTRUMENT_PROFILES, datetime.now(UTC), None),
            catalog_members=_read(store, CATALOG_MEMBERS, datetime.now(UTC), None),
        )
        return StoreView(
            published=published_sources(store),
            inputs=inputs,
            fingerprints=fingerprint_mismatches(store),
            window=window,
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


def due_sessions(lo: date, as_of: datetime, delay: timedelta, mic: str = DEFAULT_MIC) -> list[date]:
    """Sessions of ``mic`` from ``lo`` whose close plus ``delay`` is not after ``as_of``."""
    cal = _sessions(mic, lo, as_of.astimezone(UTC).date())
    return [
        d
        for d, close in zip(
            cal["session_date"].to_pylist(), cal["close_utc"].to_pylist(), strict=True
        )
        if close + delay <= as_of
    ]


# --- members ------------------------------------------------------------------------------------


def members(
    view: StoreView,
    config: DailyConfig,
    *,
    as_of: datetime,
    snapshot_precedence: Sequence[str],
    daily_code: str,
    exits: Mapping[str, date] | None = None,
) -> pa.Table:
    """Membership intervals (``instrument_id``, ``index_code``, ``valid_from``, ``valid_to``) of
    the verdict's universe as known at ``as_of``: the recipe's ``membership_intervals`` of each
    checked index with the explicit snapshot precedence; ``all_mapped``: every instrument with a
    daily-source mapping window (``index_code`` null)."""
    inputs = view.inputs
    if "all_mapped" in config.verdict_universe:
        rows = mapping_rows(view.identifiers, daily_code)
        return pa.table(
            {
                "instrument_id": rows["instrument_id"],
                "index_code": pa.nulls(rows.num_rows, pa.string()),
                "valid_from": rows["valid_date"],
                "valid_to": rows["valid_to"],
            }
        )
    parts = []
    if "indices" in config.verdict_universe:
        parts += [
            membership_intervals(
                inputs.snapshots,
                inputs.identifiers,
                index_code=index,
                as_of=as_of,
                precedence=tuple(snapshot_precedence),
            ).select(list(_MEMBER_COLUMNS))
            for index in config.verdict_indices
        ]
    if "catalog" in config.verdict_universe:
        anchors = _inception_anchors(inputs.profiles)
        if inputs.prices.num_rows:
            # a member whose profile has no inception yet starts at its first price in the window
            codes = tuple(sorted(set(inputs.prices["source_code"].to_pylist())))
            window = resolve_prices(
                inputs.prices, inputs.identifiers, as_of=as_of, precedence=codes
            )
            anchors = pa.concat_tables([anchors, window])
        parts += [
            catalog_intervals(
                inputs.catalog_members,
                inputs.profiles,
                anchors,
                catalog_code=code,
                as_of=as_of,
                exits=exits,
            ).select(list(_MEMBER_COLUMNS))
            for code in config.verdict_catalogs
        ]
    if not parts:
        return pa.table({c: pa.array([], t) for c, t in _MEMBER_TYPES.items()})
    return pa.concat_tables(parts)


def _inception_anchors(profiles: pa.Table) -> pa.Table:
    """One resolved-price-shaped row per profiled instrument at its ``inception_date``: the store
    read covers a window only, so a catalogue member's start comes from its profile (the first
    price seen by the ``profiles`` step), never from the window (a member with no price in the
    window must still be a member, its cells missing)."""
    rows = [
        r for r in profiles.select(["instrument_id", "inception_date"]).to_pylist()
        if r["inception_date"] is not None
    ]  # fmt: skip
    return pa.table(
        {
            "instrument_id": pa.array([r["instrument_id"] for r in rows], pa.string()),
            "session_date": pa.array([r["inception_date"] for r in rows], pa.date32()),
            "close": pa.array([1.0] * len(rows), pa.float64()),
            "volume": pa.nulls(len(rows), pa.int64()),
            "currency": pa.nulls(len(rows), pa.string()),
            "source_code": pa.array(["profile"] * len(rows), pa.string()),
        }
    )


def catalog_sizes(config: DailyConfig) -> dict[str, int]:
    """Catalogue code → entries not removed, for the catalogues packaged with market-data."""
    from market_data.etf_catalog import catalog_info, load_catalog

    out = {}
    for code in config.verdict_catalogs:
        try:
            catalog_info(code)
        except ValueError:  # not packaged; a bad row in a packaged one still raises below
            continue
        out[code] = sum(1 for e in load_catalog(code) if e.removed is None)
    return out


def catalog_exits(
    identifiers: pa.Table,
    delistings: Mapping[str, date],
    daily_code: str,
    active: Mapping[str, set[str]] | None,
) -> dict[str, date]:
    """Instrument → exclusive end date (delisting day + 1) from the daily source's delisting
    evidence (ticker → last day). A ticker maps through the daily source's ``source_symbol``
    windows valid on its delisting day, never through a ticker label: tickers are reused.

    No exit while the newest active list (``active``: ticker → composite FIGIs) still carries
    the instrument: its composite FIGI under any ticker (a rename the mapper may not follow), or
    the delisted ticker without a composite FIGI (nothing says it is another security). No exit
    at all without an active list. The instrument then stays a member and its gaps are seen."""
    if active is None:
        return {}
    listed = set().union(*active.values())
    figis = composite_figis(identifiers)
    rows = (
        mapping_rows(identifiers, daily_code)
        .select(["instrument_id", "id_value", "valid_date", "valid_to"])
        .to_pylist()
    )
    out: dict[str, date] = {}
    for r in rows:
        ticker = r["id_value"].split(":", 1)[1]
        day = delistings.get(ticker)
        if day is None or r["valid_date"] > day or (r["valid_to"] and day >= r["valid_to"]):
            continue
        if figis.get(r["instrument_id"], set()) & listed or active.get(ticker) == set():
            continue
        # a rename, not an exit: another daily-source window of the instrument runs past the day
        alive = any(
            o["instrument_id"] == r["instrument_id"]
            and o["id_value"] != r["id_value"]
            and (o["valid_to"] is None or o["valid_to"] > day + timedelta(days=1))
            for o in rows
        )
        if alive:
            continue
        end = day + timedelta(days=1)
        out[r["instrument_id"]] = min(end, out.get(r["instrument_id"], end))
    return out


def member_counts(
    table: pa.Table, checked: Sequence[date], *, starts: Mapping[str, date]
) -> dict[tuple[str, date], int]:
    """(index, session) -> members, for every checked index and every checked session on or
    after the index's first snapshot (``starts``; zeros included). A session before an index's
    first snapshot is not one of its member sessions (a new index is not empty, it is younger);
    an index without a start counts no session."""
    out: dict[tuple[str, date], int] = {}
    rows = table.to_pylist()
    for index in sorted({r["index_code"] for r in rows if r["index_code"] is not None}):
        if index not in starts:
            continue
        mine = [r for r in rows if r["index_code"] == index]
        for day in checked:
            if day < starts[index]:
                continue
            out[(index, day)] = len(
                {
                    r["instrument_id"]
                    for r in mine
                    if r["valid_from"] <= day and (r["valid_to"] is None or day < r["valid_to"])
                }
            )
    return out


def first_snapshots(
    snapshots: pa.Table, indices: Sequence[str], precedence: Sequence[str]
) -> dict[str, date]:
    """Index -> the date of its first snapshot of a ``precedence`` source (any source when the
    precedence is empty); an index without one is left out."""
    rows = snapshots
    if precedence:
        rows = rows.filter(pc.is_in(rows["source_code"], value_set=pa.array(list(precedence))))
    out: dict[str, date] = {}
    for index in indices:
        first = pc.min(rows.filter(pc.equal(rows["index_code"], index))["valid_date"]).as_py()
        if first is not None:
            out[index] = first
    return out


def unresolved_table(
    view: StoreView, config: DailyConfig, *, as_of: datetime, snapshot_precedence: Sequence[str]
) -> pa.Table:
    """The recipe's ``unresolved_members`` of every checked index (the same snapshot precedence
    and ``as_of`` as ``members``): member symbols whose symbol maps to no instrument. Empty for
    the ``all_mapped`` universe (no snapshot involved)."""
    if "all_mapped" in config.verdict_universe or "indices" not in config.verdict_universe:
        return pa.table(
            {"first_seen": pa.array([], pa.date32()), "valid_to": pa.array([], pa.date32())}
        )
    inputs = view.inputs
    return pa.concat_tables(
        [
            unresolved_members(
                inputs.snapshots,
                inputs.identifiers,
                index_code=index,
                as_of=as_of,
                precedence=tuple(snapshot_precedence),
            )
            for index in config.verdict_indices
        ]
    )


def unresolved_cells(table: pa.Table, checked: Sequence[date]) -> int:
    """(unresolved member symbol, checked session) pairs: sessions in the symbol's
    ``[first_seen, valid_to)`` (a null ``valid_to`` is open)."""
    days = sorted(set(checked))
    n = 0
    for r in table.select(["first_seen", "valid_to"]).to_pylist():
        n += sum(
            1 for d in days if r["first_seen"] <= d and (r["valid_to"] is None or d < r["valid_to"])
        )
    return n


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


def composite_figis(identifiers: pa.Table) -> dict[str, set[str]]:
    """Instrument -> its composite FIGIs, ended labels included (a delisting ends them, the FIGI
    stays the instrument's); a label closed on its own first day was a correction: left out."""
    out: dict[str, set[str]] = {}
    for r in label_rows(identifiers, "composite_figi", "figi").to_pylist():
        if r["valid_to"] is None or r["valid_to"] > r["valid_date"]:
            out.setdefault(r["instrument_id"], set()).add(r["figi"])
    return out


def member_tickers(view: StoreView, member_table: pa.Table, today: date) -> set[str]:
    """The plain tickers valid ``today`` of the instruments that are members ``today``."""
    current = {
        r["instrument_id"]
        for r in member_table.to_pylist()
        if r["valid_from"] <= today and (r["valid_to"] is None or today < r["valid_to"])
    }
    labels = label_rows(view.identifiers, "ticker", "ticker").to_pylist()
    return {
        r["ticker"]
        for r in labels
        if r["instrument_id"] in current
        and r["valid_date"] <= today
        and (r["valid_to"] is None or today < r["valid_to"])
    }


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
    junction_files: tuple[str, ...]  # the history-file sources a daily series may follow


@dataclass(frozen=True)
class Evidence:
    """The archived provider proofs (read once, refreshed only after a fetch that adds some)."""

    active: dict[str, set[str]] | None  # the active list: ticker -> composite FIGIs
    delistings: dict[str, date]
    absent: dict[str, date]

    @property
    def active_figis(self) -> set[str] | None:
        """Every composite FIGI of the active list (None: no such list)."""
        return None if self.active is None else set().union(*self.active.values())


def read_evidence(ctx: Context) -> Evidence:
    return Evidence(
        massive_active_tickers(ctx.archive, ctx.daily),
        massive_delistings(ctx.archive, ctx.daily),
        tiingo_absent(ctx.archive, ctx.fallback_code),
    )


def refresh_absent(ctx: Context, evidence: Evidence) -> Evidence:
    """``evidence`` with the fallback source's absence proofs read again (after its fetches);
    the daily source's lists are unchanged by them and are not parsed again."""
    return Evidence(
        evidence.active, evidence.delistings, tiingo_absent(ctx.archive, ctx.fallback_code)
    )


@dataclass(frozen=True)
class Evaluation:
    verdict: Verdict
    compositions: dict[str, str]
    grace_exceeded: bool


def _volume_basis_of(prices: pa.Table, ctx: Context):
    """(source_code, session) → volume basis: a stored non-null basis of the source when the
    source has exactly one (a history file's manifest), else the daily adapter's rule for the
    daily source (rows published before ``volume_basis`` existed are null), else None."""
    stored: dict[str, set[str]] = {}
    if "volume_basis" in prices.column_names:
        for r in prices.select(["source_code", "volume_basis"]).to_pylist():
            if r["volume_basis"] is not None:
                stored.setdefault(r["source_code"], set()).add(r["volume_basis"])
    daily_code = ctx.daily.source_code
    rule = getattr(ctx.daily, "volume_basis", None)

    def basis(source_code: str, day: date) -> str | None:
        if source_code == daily_code and rule is not None:
            return rule(day)
        found = stored.get(source_code, set())
        return next(iter(found)) if len(found) == 1 else None

    return basis


def _between(table: pa.Table, column: str, lo: date, hi: date) -> pa.Table:
    day = table[column]
    return table.filter(pc.and_(pc.greater_equal(day, lo), pc.less_equal(day, hi)))


def evaluate(
    view: StoreView,
    ctx: Context,
    member_table: pa.Table,
    checked: Sequence[date],
    evidence: Evidence,
) -> Evaluation:
    """The verdict (spec §6.3) over ``checked`` sessions, the inputs limited to those sessions
    (plus the one before, for the first move) and the members.

    The publication grace (spec §6.2.3) is exceeded when a session still holds
    ``session_not_published`` cells while at least ``publication_grace_sessions`` LATER sessions
    are due (close + ``publication_delay`` not after ``as_of``), published or not: a feed that
    answers empty for every session degrades, it never reads as a quiet pass."""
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
        active_figis=evidence.active_figis,
        delistings=evidence.delistings,
        tiingo_absent=evidence.absent,
        exceptions=ctx.exceptions,
        sessions=days,
        published_sessions=published,
        massive_code=code,
    )
    # every instrument ever a member in the window: ``decide`` keeps the issues on member cells
    issues = quality_issues(
        prices,
        actions,
        member_ids,
        jump_threshold=config.jump_threshold,
        junction_max_gap=config.junction_max_gap,
        # one junction check per history-file source (none: no junction is checked)
        junction_sources=[(f, code) for f in ctx.junction_files],
        volume_basis_of=_volume_basis_of(inputs.prices, ctx),
        volume_max_ratio=config.volume_junction_max_ratio,
    )
    fired: list[str] = []
    if "catalog" in config.verdict_universe:
        fired += catalog_guard(
            member_table, config.verdict_catalogs, days, expected=catalog_sizes(config)
        )
    if "indices" in config.verdict_universe:
        starts = first_snapshots(inputs.snapshots, config.verdict_indices, ctx.snapshot_precedence)
        fired += guards(
            inputs.snapshots,
            config.verdict_indices,
            ctx.as_of.astimezone(UTC).date(),
            config.max_snapshot_age_days,
            member_counts(member_table, days, starts=starts),
        )
        fired = sorted(set(fired))
    unresolved = unresolved_cells(
        unresolved_table(
            view, config, as_of=ctx.as_of, snapshot_precedence=ctx.snapshot_precedence
        ),
        days,
    )
    not_published = cells.filter(pc.equal(cells["cls"], "session_not_published"))
    waiting = set(not_published["session"].to_pylist())
    exceeded = False
    if waiting:
        due = due_sessions(min(waiting), ctx.as_of, config.publication_delay)
        exceeded = any(
            sum(1 for d in due if d > s) >= config.publication_grace_sessions for s in waiting
        )
    recheck = to_recheck(ctx.exceptions, ctx.as_of.astimezone(UTC).date()).num_rows
    verdict = decide(cells, issues, fired, recheck, exceeded, unresolved=unresolved)
    return Evaluation(verdict, compositions, exceeded)


def _compositions(snapshots: pa.Table, indices: Sequence[str]) -> dict[str, str]:
    out = {}
    for index in indices:
        newest = pc.max(snapshots.filter(pc.equal(snapshots["index_code"], index))["valid_date"])
        if newest.as_py() is not None:
            out[index] = newest.as_py().isoformat()
    return out


def symbols_due(archive: RawArchive, daily: Any, now: datetime, max_age: timedelta) -> bool:
    """Both symbols lists are fetched again when the OLDER of the two lists' newest archived
    fetches (``ok`` or ``empty``) is more than ``max_age`` before ``now``, or one list has none."""
    newest: dict[str | None, datetime] = {}
    for r in archive.history(daily.source_code, WHOLE_MARKET_SYMBOL, "symbols"):
        if r.status in ("ok", "empty"):
            tag = daily.symbols_list(r)
            if tag not in newest or r.fetched_at > newest[tag]:
                newest[tag] = r.fetched_at
    lists = [newest.get(ACTIVE_LIST), newest.get(INACTIVE_LIST)]
    return any(t is None or now - t > max_age for t in lists)


# --- landing and OpenFIGI -----------------------------------------------------------------------


def market_pending(landing: Path, tables: Sequence[str] = MARKET_TABLES) -> int:
    """Market batches waiting in ``landing`` (as the publisher counts them)."""
    count = 0
    for table in tables:
        directory = landing / table
        if directory.is_dir():
            count += sum(
                1 for p in directory.iterdir() if p.is_dir() and not p.name.startswith(".tmp-")
            )
    return count


def spelling(ticker: str) -> str:
    """A ticker compared across spellings: upper-case, ``.`` ``/`` and ``-`` taken as one
    (``BRK.B``, ``BRK/B`` and ``brk-b`` are the same class share)."""
    return ticker.upper().replace(".", "-").replace("/", "-")


_INDEX_EPOCH = date(2020, 1, 1)


def session_index(day: date, mic: str = DEFAULT_MIC) -> int:
    """The number of ``mic`` sessions from 2020-01-01 to ``day`` included: consecutive sessions
    give consecutive numbers (the night ordinal of the OpenFIGI rotation)."""
    return _sessions(mic, _INDEX_EPOCH, day).num_rows


def priced_in(spans: Sequence[pa.Table], code: str, fetched: Sequence[date]) -> set[str]:
    """The daily source's symbols priced on or after the first session fetched this run (their
    span's ``last_date``): the series still alive tonight."""
    if not fetched:
        return set()
    first = min(fetched)
    out: set[str] = set()
    for table in spans:
        for r in table.select(["source_code", "source_symbol", "last_date"]).to_pylist():
            if r["source_code"] == code and r["last_date"] is not None and r["last_date"] >= first:
                out.add(r["source_symbol"])
    return out


def _rotate(items: list[int], step: int) -> list[int]:
    if not items:
        return items
    k = step % len(items)
    return items[k:] + items[:k]


class CappedFigi:
    """An OpenFIGI client asking at most ``max_jobs`` jobs a run (spec §6.2.6).

    - Group 1, the plain tickers of the verdict's current members (mapped or not), gets at most
      ``max(1, max_jobs // 2)`` slots a night, rotated by ``night`` times those slots (a member
      OpenFIGI keeps refusing holds no slot for good).
    - Every remaining slot goes to ONE pool: the mapped tickers priced in a session fetched this
      run (``priced``; a mapped series whose span ended is never asked) and every other
      unmapped ticker, rotated by ``night`` times the pool's slots.
    - Slots the pool leaves unused go back to the rest of group 1.

    ``night`` is the run's session ordinal (``session_index``): consecutive nights ask
    consecutive slices, so with stable groups a pool of N jobs given s slots is covered in
    ceil(N / s) nights. Tickers are compared by ``spelling``. Jobs not sent read as "no
    identifier found" (``NOT_ASKED``): the series stays unresolved this night, as without
    OpenFIGI. ``asked`` counts the jobs sent (answered). A provider failure (``OpenFigiError``,
    an HTTP or transport error: a 429 still refused after the client's retries) answers every
    job of the call ``NOT_ASKED``, is kept in ``failed`` (the exception type) and ends the
    asking for this run: the map goes on without OpenFIGI (spec D8: degraded, not error)."""

    NOT_ASKED = {"warning": "not asked this run (per-run cap)"}
    PROVIDER_ERRORS: tuple[type[BaseException], ...] = (OpenFigiError, httpx.HTTPError)

    def __init__(
        self,
        client: Any,
        max_jobs: int,
        *,
        members: set[str],
        mapped: set[str],
        priced: set[str],
        night: int,
    ) -> None:
        self._client, self._max, self._night = client, max_jobs, night
        self._first = {spelling(t) for t in members}
        self._mapped = {spelling(t) for t in mapped}
        self._priced = {spelling(t) for t in priced}
        self.asked = 0
        self.failed: str | None = None

    def order(self, jobs: Sequence[Mapping[str, Any]]) -> list[int]:
        """The positions of the jobs this call sends, in sending order (at most the slots
        left: ``max_jobs - asked``)."""
        members: list[int] = []
        pool: list[int] = []
        for i, job in enumerate(jobs):
            ticker = spelling(str(job.get("idValue", "")))
            if ticker in self._first:
                members.append(i)
            elif ticker not in self._mapped or ticker in self._priced:
                pool.append(i)
        slots = max(0, self._max - self.asked)
        share = min(len(members), max(1, self._max // 2), slots)
        members = _rotate(members, self._night * share)
        pool_slots = slots - share
        chosen = members[:share] + _rotate(pool, self._night * pool_slots)[:pool_slots]
        return chosen + members[share : share + slots - len(chosen)]

    def map(self, jobs: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = [dict(self.NOT_ASKED) for _ in jobs]
        if self.failed is not None:
            return out
        chosen = self.order(jobs)
        try:
            answers = self._client.map([jobs[i] for i in chosen]) if chosen else []
        except self.PROVIDER_ERRORS as exc:
            self.failed = type(exc).__name__
            return out
        self.asked += len(chosen)
        for i, answer in zip(chosen, answers, strict=True):
            out[i] = answer
        return out
