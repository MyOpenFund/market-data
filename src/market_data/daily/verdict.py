"""The daily verdict: one honest, binary outcome over (index member, session) cells (spec §6.3).

Every cell (an instrument that is a member of a checked index on a checked session, once even
when it belongs to several indices) gets exactly one class, the first that applies in this order:

1. ``ok``: a price under the explicit precedence.
2. ``session_not_published``: no price for the cell and the daily source has no price at all
   for that session yet (the run task decides whether its grace is exceeded).
3. ``explained_exception``: a row of the reviewed exceptions file covers it.
4. ``explained_provider``: the cell's ticker is in the daily source's inactive list with a
   delisting date on or before the session, the fallback source answered ``not_found`` or
   empty for it up to the session or later, and the instrument's composite FIGI is not in the
   daily source's active list (a rename with a stale ticker is alive, not delisted).
5. ``unmapped``: no source-symbol mapping of the daily source covers the session (a rename or a
   new listing). Unexplained.
6. ``missing``: anything else. Unexplained.

The outcome is ``ok`` iff no cell is unexplained, no quality issue on a member cell, no guard,
no unresolved member and no exceeded grace; otherwise ``degraded``. Thresholds and source codes
are parameters. Inputs are already limited to the checked members and sessions by the caller;
every step is a vectorised pyarrow/numpy operation (joins and masks), no Python loop per cell.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from market_data.daily.symbols import tiingo_symbol

CELL_CLASSES = (
    "ok",
    "explained_provider",
    "explained_exception",
    "unmapped",
    "missing",
    "session_not_published",
)
EXPLAINED = ("ok", "explained_provider", "explained_exception", "session_not_published")
UNCLASSIFIED = "unclassified"  # reason for a cell with a null class (never produced here)
ISSUES = ("jump_without_action", "junction_gap", "volume_basis_junction")
GUARDS = ("composition_stale", "no_members", "catalog_empty", "catalog_incomplete")
UNRESOLVED = "members_unresolved"  # reason: a member symbol that maps to no instrument

CELLS_SCHEMA = pa.schema(
    [
        ("instrument_id", pa.string()),
        ("session", pa.date32()),
        ("cls", pa.string()),
        ("ticker", pa.string()),
    ]
)
ISSUES_SCHEMA = pa.schema(
    [("instrument_id", pa.string()), ("session", pa.date32()), ("issue", pa.string())]
)
# the degrading issues a verdict keeps: those on member cells, with the cell's public ticker
MEMBER_ISSUES_SCHEMA = ISSUES_SCHEMA.append(pa.field("ticker", pa.string()))

_OPEN = np.iinfo(np.int32).max  # a null valid_to (open interval), in days since the epoch
_EPOCH = date(1970, 1, 1)


def _days(column: pa.ChunkedArray | pa.Array, fill: int | None = None) -> np.ndarray:
    """A date32 column as int days since the epoch (nulls -> ``fill``)."""
    ints = pc.cast(column, pa.int32())
    if fill is not None:
        ints = pc.fill_null(ints, fill)
    return np.asarray(ints.to_numpy(zero_copy_only=False), dtype=np.int64)


def _hits(
    cells: pa.Table,
    intervals: pa.Table,
    start: str,
    end: str,
    *,
    inclusive_end: bool = False,
) -> pa.Table:
    """Rows ``(_i, ...)`` of ``intervals`` joined on instrument_id whose [start, end) (or
    [start, end] when ``inclusive_end``) covers the cell's session; a null end is open."""
    right = intervals.rename_columns(
        ["_" + n if n != "instrument_id" else n for n in intervals.column_names]
    )
    joined = cells.select(["_i", "instrument_id", "session"]).join(
        right, keys="instrument_id", join_type="inner"
    )
    s = _days(joined["session"])
    a = _days(joined["_" + start], fill=_OPEN)
    b = _days(joined["_" + end], fill=_OPEN)
    covered = (a <= s) & ((s <= b) if inclusive_end else (s < b))
    return joined.filter(pa.array(covered, type=pa.bool_()))


def _usable_close(close: pa.ChunkedArray) -> pa.ChunkedArray:
    """A close a cell or a move can rest on: present, finite and > 0 (null -> False)."""
    return pc.fill_null(pc.and_(pc.is_finite(close), pc.greater(close, 0)), False)


def _mask(n: int, rows: pa.Table) -> np.ndarray:
    out = np.zeros(n, dtype=bool)
    out[rows["_i"].to_numpy()] = True
    return out


def _member_cells(members: pa.Table, sessions: Sequence[date]) -> pa.Table:
    if members["valid_from"].null_count:
        raise ValueError("members: valid_from must not be null")
    days = np.array(sorted({(d - _EPOCH).days for d in sessions}), dtype=np.int64)
    a = _days(members["valid_from"], fill=_OPEN)
    b = _days(members["valid_to"], fill=_OPEN)
    rows, cols = np.nonzero((a[:, None] <= days[None, :]) & (days[None, :] < b[:, None]))
    table = pa.table(
        {
            "instrument_id": members["instrument_id"].take(pa.array(rows, type=pa.int64())),
            "session": pc.cast(pa.array(days[cols], type=pa.int32()), pa.date32()),
        }
    )
    table = table.group_by(["instrument_id", "session"]).aggregate([])
    table = table.sort_by([("instrument_id", "ascending"), ("session", "ascending")])
    return table.append_column("_i", pa.array(np.arange(table.num_rows), type=pa.int64()))


def _cell_tickers(cells: pa.Table, member_tickers: pa.Table) -> pa.Array:
    """The plain ticker valid on each cell's session (the latest-starting one when several);
    null when none."""
    hits = _hits(cells, member_tickers, "valid_date", "valid_to").sort_by(
        [("_i", "ascending"), ("_valid_date", "descending"), ("_ticker", "ascending")]
    )
    idx = hits["_i"].to_numpy()
    first = np.unique(idx, return_index=True)[1]
    out = np.full(cells.num_rows, None, dtype=object)
    out[idx[first]] = np.asarray(hits["_ticker"].to_numpy(zero_copy_only=False))[first]
    return pa.array(out, type=pa.string())


def _provider_proved(
    cells: pa.Table,
    ticker: pa.Array,
    delistings: Mapping[str, date],
    tiingo_absent: Mapping[str, date],
    alive: np.ndarray,  # per cell: the instrument may still be listed (never provider-explained)
) -> np.ndarray:
    # Lookup over the distinct tickers of the cells (a few hundred), then a vectorised take.
    names, delisted, proved = [], [], []
    for t in pc.unique(ticker.drop_null()).to_pylist():
        proof = tiingo_absent.get(tiingo_symbol(t))
        if t in delistings and proof is not None:
            names.append(t)
            delisted.append((delistings[t] - _EPOCH).days)
            proved.append((proof - _EPOCH).days)
    if not names:
        return np.zeros(cells.num_rows, dtype=bool)
    pos = pc.index_in(ticker, value_set=pa.array(names, type=pa.string()))
    found = np.asarray(pc.is_valid(pos).to_numpy(zero_copy_only=False), dtype=bool)
    k = np.asarray(pc.fill_null(pos, 0).to_numpy(zero_copy_only=False), dtype=np.int64)
    s = _days(cells["session"])
    return found & ~alive & (np.array(delisted)[k] <= s) & (np.array(proved)[k] >= s)


def classify_cells(
    *,
    members: pa.Table,
    prices: pa.Table,
    massive_mapped: pa.Table,
    member_tickers: pa.Table,
    member_figis: pa.Table,
    active_figis: set[str] | None,
    delistings: Mapping[str, date],
    tiingo_absent: Mapping[str, date],
    exceptions: pa.Table,
    sessions: Sequence[date],
    published_sessions: set[date],
    massive_code: str,
) -> pa.Table:
    """One class per (member, session) cell; ``CELLS_SCHEMA`` sorted by (instrument_id, session).

    - ``members``: ``instrument_id`` (string), ``valid_from`` (date32), ``valid_to`` (date32,
      null = open): half-open membership intervals of the checked indices (as
      ``membership_intervals`` gives them; duplicates across indices allowed, one cell each).
      A null ``valid_from`` is a ``ValueError``.
    - ``prices``: resolved prices under the explicit precedence (``resolve_prices`` output:
      ``instrument_id``, ``session_date``, ``close``, ...). A finite close > 0 makes a cell ``ok``
      (null, NaN, infinite, zero or negative: not ``ok``).
    - ``massive_mapped``: ``instrument_identifiers`` rows (contract schema); a cell is mapped when
      a row with ``source_code == massive_code`` and ``id_scheme == "source_symbol"`` covers the
      session (``valid_date <= s < valid_to``, null = open).
    - ``member_tickers``: ``instrument_id``, ``ticker`` (string), ``valid_date``, ``valid_to``:
      the plain ticker valid on a session (evidence lookup and report); none gives a null ticker.
    - ``member_figis``: ``instrument_id``, ``composite_figi`` (string): the instruments' composite
      FIGIs (several rows per instrument allowed; an instrument without one keeps the two-proof
      rule).
    - ``active_figis``: the composite FIGIs of the daily source's newest non-empty active list
      (``evidence.massive_active_figis``); an instrument with one of them is never
      ``explained_provider``. None (no usable active list archived): no instrument with a
      composite FIGI in ``member_figis`` is ever ``explained_provider`` (aliveness unproved).
    - ``delistings``: ticker -> delisting date (``evidence.massive_delistings``).
    - ``tiingo_absent``: fallback symbol -> latest proved-absent session
      (``evidence.tiingo_absent``); a ticker is looked up under its fallback spelling.
    - ``exceptions``: the reviewed exceptions table (``load_exceptions``), inclusive ranges.
    - ``sessions``: the checked sessions.
    - ``published_sessions``: sessions for which the store holds at least one price of the daily
      source (any instrument).
    """
    cells = _member_cells(members, sessions)
    n = cells.num_rows
    priced = prices.filter(_usable_close(prices["close"])).select(["instrument_id", "session_date"])
    ok = _mask(
        n,
        cells.join(
            priced.rename_columns(["instrument_id", "session"]),
            keys=["instrument_id", "session"],
            join_type="inner",
        ),
    )
    published = pa.array(sorted(published_sessions), type=pa.date32())
    not_published = ~np.asarray(
        pc.is_in(cells["session"], value_set=published).to_numpy(zero_copy_only=False), dtype=bool
    )
    exception = _mask(
        n,
        _hits(
            cells,
            exceptions.select(["instrument_id", "session_from", "session_to"]),
            "session_from",
            "session_to",
            inclusive_end=True,
        ),
    )
    ticker = _cell_tickers(
        cells, member_tickers.select(["instrument_id", "ticker", "valid_date", "valid_to"])
    )
    with_figi = member_figis.filter(pc.is_valid(member_figis["composite_figi"]))
    if active_figis is not None:
        with_figi = with_figi.filter(
            pc.is_in(
                with_figi["composite_figi"],
                value_set=pa.array(sorted(active_figis), type=pa.string()),
            )
        )
    alive_ids = with_figi["instrument_id"]
    alive = np.asarray(
        pc.is_in(cells["instrument_id"], value_set=pc.unique(alive_ids)).to_numpy(
            zero_copy_only=False
        ),
        dtype=bool,
    )
    provider = _provider_proved(cells, ticker, delistings, tiingo_absent, alive)
    links = massive_mapped.filter(
        pc.and_(
            pc.equal(massive_mapped["source_code"], massive_code),
            pc.equal(massive_mapped["id_scheme"], "source_symbol"),
        )
    ).select(["instrument_id", "valid_date", "valid_to"])
    mapped = _mask(n, _hits(cells, links, "valid_date", "valid_to"))

    cls = np.select(
        [ok, not_published, exception, provider, ~mapped],
        ["ok", "session_not_published", "explained_exception", "explained_provider", "unmapped"],
        default="missing",
    )
    return pa.table(
        {
            "instrument_id": cells["instrument_id"],
            "session": cells["session"],
            "cls": pa.array(cls.tolist(), type=pa.string()),
            "ticker": ticker,
        },
        schema=CELLS_SCHEMA,
    )


def quality_issues(
    prices: pa.Table,
    actions: pa.Table,
    members: set[str],
    *,
    jump_threshold: float,
    junction_max_gap: float,
    junction_sources: tuple[str, str] | Sequence[tuple[str, str]],
    volume_basis_of: Callable[[str, date], str | None] | None = None,
    volume_max_ratio: float = 3.0,
) -> pa.Table:
    """Degrading quality issues on index members; ``ISSUES_SCHEMA`` sorted.

    ``prices`` is ``resolve_prices`` output (``instrument_id``, ``session_date``, ``close``,
    ``source_code``), including the session before the first checked one so the first move is
    seen; ``actions`` is ``resolve_actions`` output (``instrument_id``, ``ex_date``,
    ``action_type``, ``ratio_old``, ``ratio_new``). Closes that are null, non-finite or not > 0
    are ignored. Per member:

    - ``jump_without_action``: over consecutive available sessions, ``|close_t / close_prev - 1|
      > jump_threshold`` and no action of that instrument (any type) with ex-date t.
    - ``junction_gap``: at every switch, i.e. for each maximal run of ``junction_sources[0]``
      sessions (other sources in between do not break a run), ``last`` = the run's last close
      and ``first`` = the next later ``junction_sources[1]`` close (whatever other sources lie
      between), and ``|first * F / last - 1| > junction_max_gap``, F the product of
      ``ratio_new / ratio_old`` of the actions with both ratios > 0 and an ex-date in
      (last session, first session]. The issue is dated on the first session.
      ``junction_sources`` is one (file source, daily source) pair or a sequence of pairs, one
      per history-file source; each pair is checked on its own.
    - ``volume_basis_junction``: with ``volume_basis_of(source_code, session)`` given, two
      consecutive sessions of a member whose volume bases are known and differ, and whose
      volumes (both > 0) differ by more than ``volume_max_ratio`` either way.
    """
    member_ids = pa.array(sorted(members), type=pa.string())
    p = prices.filter(
        pc.and_(
            pc.is_in(prices["instrument_id"], value_set=member_ids), _usable_close(prices["close"])
        )
    ).sort_by([("instrument_id", "ascending"), ("session_date", "ascending")])
    ids = np.asarray(p["instrument_id"].to_numpy(zero_copy_only=False), dtype=object)
    days = _days(p["session_date"])
    close = np.asarray(p["close"].to_numpy(zero_copy_only=False), dtype=np.float64)
    same = ids[1:] == ids[:-1]
    with np.errstate(divide="ignore", invalid="ignore"):
        move = close[1:] / close[:-1]

    def at(positions: np.ndarray) -> pa.Table:
        return pa.table(
            {
                "instrument_id": pa.array(ids[positions].tolist(), type=pa.string()),
                "session": pc.cast(pa.array(days[positions], type=pa.int32()), pa.date32()),
            }
        )

    # jump: the move into session i+1, unless an action of that instrument has that ex-date
    jumps = at(np.nonzero(same & (np.abs(move - 1) > jump_threshold))[0] + 1)
    ex = actions.select(["instrument_id", "ex_date"]).rename_columns(["instrument_id", "session"])
    jumps = jumps.join(ex, keys=["instrument_id", "session"], join_type="left anti")

    if not junction_sources:
        pairs_list = []
    elif isinstance(junction_sources[0], str):
        pairs_list = [junction_sources]
    else:
        pairs_list = list(junction_sources)
    junctions = pa.concat_tables(
        [_junctions(p, actions, junction_max_gap, tuple(pair)) for pair in pairs_list]
    ) if pairs_list else pa.table({"instrument_id": pa.array([], pa.string()),
                                   "session": pa.array([], pa.date32())})  # fmt: skip
    volume = _volume_junctions(p, volume_basis_of, volume_max_ratio)

    out = pa.concat_tables(
        [
            jumps.append_column(
                "issue", pa.array(["jump_without_action"] * jumps.num_rows, pa.string())
            ),
            junctions.append_column(
                "issue", pa.array(["junction_gap"] * junctions.num_rows, pa.string())
            ),
            volume.append_column(
                "issue", pa.array(["volume_basis_junction"] * volume.num_rows, pa.string())
            ),
        ]
    ).cast(ISSUES_SCHEMA)
    return out.sort_by(
        [("instrument_id", "ascending"), ("session", "ascending"), ("issue", "ascending")]
    )


def _volume_junctions(
    p: pa.Table, basis_of: Callable[[str, date], str | None] | None, max_ratio: float
) -> pa.Table:
    """``(instrument_id, session)`` where the volume basis changes and the volume jumps."""
    out = {"instrument_id": [], "session": []}
    if basis_of is not None and p.num_rows:
        rows = p.select(["instrument_id", "session_date", "volume", "source_code"]).to_pylist()
        for prev, cur in zip(rows, rows[1:], strict=False):
            if prev["instrument_id"] != cur["instrument_id"]:
                continue
            b0 = basis_of(prev["source_code"], prev["session_date"])
            b1 = basis_of(cur["source_code"], cur["session_date"])
            v0, v1 = prev["volume"], cur["volume"]
            if b0 is None or b1 is None or b0 == b1 or not v0 or not v1 or v0 <= 0 or v1 <= 0:
                continue
            if max(v1 / v0, v0 / v1) > max_ratio:
                out["instrument_id"].append(cur["instrument_id"])
                out["session"].append(cur["session_date"])
    return pa.table(
        {"instrument_id": pa.array(out["instrument_id"], pa.string()),
         "session": pa.array(out["session"], pa.date32())}
    )  # fmt: skip


def catalog_guard(
    members: pa.Table,
    catalogs: Sequence[str],
    days: Sequence[date],
    *,
    expected: Mapping[str, int] | None = None,
) -> list[str]:
    """``catalog_empty`` when a checked catalogue has no member on a checked session (rows of
    ``members`` with ``index_code`` = the catalogue code); ``catalog_incomplete`` when it has
    fewer distinct members than ``expected[code]`` (the entries of the catalogue file not
    removed: an entry never published, or published without prices, is never silently skipped)."""
    rows = members.select(["instrument_id", "index_code", "valid_from", "valid_to"]).to_pylist()
    fired: set[str] = set()
    for code, want in (expected or {}).items():
        if (
            code in catalogs
            and len({r["instrument_id"] for r in rows if r["index_code"] == code}) < want
        ):
            fired.add("catalog_incomplete")
    for code in catalogs:
        mine = [r for r in rows if r["index_code"] == code]
        for d in days:
            if not any(r["valid_from"] <= d and (r["valid_to"] is None or d < r["valid_to"])
                       for r in mine):  # fmt: skip
                fired.add("catalog_empty")
    return sorted(fired)


def _junctions(
    p: pa.Table, actions: pa.Table, junction_max_gap: float, junction_sources: tuple[str, str]
) -> pa.Table:
    """``(instrument_id, session)`` of the junctions beyond the gap (see ``quality_issues``)."""
    first_src, second_src = junction_sources
    # Keep only the two sources' rows: a switch is then a first -> second pair of neighbours of
    # one instrument (other sources between them are skipped, whatever they are).
    rows = p.filter(pc.is_in(p["source_code"], value_set=pa.array(list(junction_sources))))
    rows = rows.sort_by([("instrument_id", "ascending"), ("session_date", "ascending")])
    ids = np.asarray(rows["instrument_id"].to_numpy(zero_copy_only=False), dtype=object)
    src = np.asarray(rows["source_code"].to_numpy(zero_copy_only=False), dtype=object)
    days = _days(rows["session_date"])
    close = np.asarray(rows["close"].to_numpy(zero_copy_only=False), dtype=np.float64)
    k = np.nonzero((ids[1:] == ids[:-1]) & (src[:-1] == first_src) & (src[1:] == second_src))[0]
    pairs = pa.table(
        {
            "instrument_id": pa.array(ids[k + 1].tolist(), type=pa.string()),
            "session": pc.cast(pa.array(days[k + 1], type=pa.int32()), pa.date32()),
            "_last": pc.cast(pa.array(days[k], type=pa.int32()), pa.date32()),
            "_first_close": pa.array(close[k + 1], type=pa.float64()),
            "_last_close": pa.array(close[k], type=pa.float64()),
        }
    )
    pairs = pairs.append_column("_k", pa.array(np.arange(pairs.num_rows), type=pa.int64()))
    log_factor = np.zeros(pairs.num_rows)
    splits = actions.filter(
        pc.fill_null(
            pc.and_(pc.greater(actions["ratio_old"], 0), pc.greater(actions["ratio_new"], 0)),
            False,
        )
    )
    if splits.num_rows:
        joined = pairs.select(["_k", "instrument_id", "_last", "session"]).join(
            splits.select(["instrument_id", "ex_date", "ratio_old", "ratio_new"]),
            keys="instrument_id",
            join_type="inner",
        )
        e = _days(joined["ex_date"])
        within = (_days(joined["_last"]) < e) & (e <= _days(joined["session"]))
        joined = joined.filter(pa.array(within, type=pa.bool_()))
        ratio = np.asarray(joined["ratio_new"].to_numpy(), dtype=np.float64) / np.asarray(
            joined["ratio_old"].to_numpy(), dtype=np.float64
        )
        np.add.at(log_factor, joined["_k"].to_numpy(), np.log(ratio))
    move = np.asarray(pairs["_first_close"].to_numpy(), dtype=np.float64) / np.asarray(
        pairs["_last_close"].to_numpy(), dtype=np.float64
    )
    gap = np.abs(move * np.exp(log_factor) - 1) > junction_max_gap
    return pairs.filter(pa.array(gap, type=pa.bool_())).select(["instrument_id", "session"])


def guards(
    snapshots: pa.Table,
    indices: Sequence[str],
    today: date,
    max_age_days: int,
    member_counts: Mapping[tuple[str, date], int],
) -> list[str]:
    """Guards that degrade the run whatever the cells say, sorted and unique.

    ``composition_stale``: for an index of ``indices``, the newest ``index_snapshots`` row (any
    source) is more than ``max_age_days`` days before ``today``, or there is none.
    ``no_members``: some (index, session) of ``member_counts`` has 0 members, or an index of
    ``indices`` has no entry in ``member_counts`` at all."""
    fired = set()
    for index in indices:
        dates = snapshots.filter(pc.equal(snapshots["index_code"], index))["valid_date"]
        newest = pc.max(dates).as_py()
        if newest is None or (today - newest).days > max_age_days:
            fired.add("composition_stale")
    counted = {index for index, _ in member_counts}
    if any(count == 0 for count in member_counts.values()) or set(indices) - counted:
        fired.add("no_members")
    return sorted(fired)


@dataclass
class Verdict:
    outcome: str  # "ok" or "degraded" ("error" is the run's, on an exception)
    reasons: tuple[str, ...]  # sorted, unique
    counts: dict[str, int]  # every class of CELL_CLASSES, zeros included
    gaps: pa.Table  # the non-ok cells, CELLS_SCHEMA
    to_recheck: int  # exceptions rows past recheck_by: reported, never degrading
    # the degrading quality issues (on member cells), MEMBER_ISSUES_SCHEMA
    issues: pa.Table = field(default_factory=MEMBER_ISSUES_SCHEMA.empty_table)
    unresolved: int = 0  # (unresolved member symbol, checked session) pairs
    # ISO session -> class -> cells (every class of CELL_CLASSES, zeros included)
    counts_by_session: dict[str, dict[str, int]] = field(default_factory=dict)


def _member_issues(cells: pa.Table, issues: pa.Table) -> pa.Table:
    """The issues whose (instrument, session) is a member cell, with that cell's ticker; a
    former member's move after it left the index is not a member's."""
    keyed = cells.select(["instrument_id", "session", "ticker"])
    joined = issues.select(ISSUES_SCHEMA.names).join(
        keyed, keys=["instrument_id", "session"], join_type="inner"
    )
    joined = joined.select(MEMBER_ISSUES_SCHEMA.names).cast(MEMBER_ISSUES_SCHEMA)
    return joined.sort_by(
        [("instrument_id", "ascending"), ("session", "ascending"), ("issue", "ascending")]
    )


def _counts_by_session(cells: pa.Table) -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    rows = cells.group_by(["session", "cls"]).aggregate([([], "count_all")]).to_pylist()
    for row in rows:
        day = row["session"].isoformat()
        out.setdefault(day, {c: 0 for c in CELL_CLASSES})
        if row["cls"] in out[day]:
            out[day][row["cls"]] = row["count_all"]
    return dict(sorted(out.items()))


def decide(
    cells: pa.Table,
    issues: pa.Table,
    guards: Sequence[str],
    to_recheck: int,
    grace_exceeded: bool,
    *,
    unresolved: int = 0,
) -> Verdict:
    """The binary outcome, fail-closed: ``ok`` iff there is at least one cell, every cell's class
    is in ``EXPLAINED``, no issue on a member cell, no guard, no unresolved member
    (``unresolved``: member symbols mapping to no instrument, counted per checked session) and
    the publication grace not exceeded; else ``degraded`` with the reasons (the unexplained
    classes present, ``unclassified`` for a null class, ``no_members`` for zero cells,
    ``session_not_published`` when the grace is exceeded, ``members_unresolved``, the guards,
    the issue kinds). Only the issues whose (instrument, session) is a cell count. A non-null
    class outside ``CELL_CLASSES`` is a ``ValueError`` (a bug upstream, never a silent pass)."""
    counts = {c: 0 for c in CELL_CLASSES}
    nulls = cells["cls"].null_count
    for row in pc.value_counts(cells["cls"].drop_null()).to_pylist():
        if row["values"] not in counts:
            raise ValueError("cells: unknown class (not in CELL_CLASSES)")
        counts[row["values"]] = row["counts"]
    reasons = {c for c in CELL_CLASSES if c not in EXPLAINED and counts[c]}
    if nulls:
        reasons.add(UNCLASSIFIED)
    if cells.num_rows == 0:
        reasons.add("no_members")
    if grace_exceeded:
        reasons.add("session_not_published")
    if unresolved:
        reasons.add(UNRESOLVED)
    reasons.update(guards)
    kept = _member_issues(cells, issues)
    reasons.update(pc.unique(kept["issue"]).to_pylist())
    return Verdict(
        outcome="degraded" if reasons else "ok",
        reasons=tuple(sorted(reasons)),
        counts=counts,
        gaps=cells.filter(pc.fill_null(pc.not_equal(cells["cls"], "ok"), True)),
        to_recheck=to_recheck,
        issues=kept,
        unresolved=unresolved,
        counts_by_session=_counts_by_session(cells),
    )
