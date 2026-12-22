"""From index symbol to instrument: the ``wikipedia:<symbol>`` rows of ``instrument_identifiers``
(no I/O).

The pages say who was a member, under which ticker; the daily source says which instrument a ticker
is, since its first prices. The rule between the two: one uninterrupted membership is one company.
When the daily source gives the ticker exactly one instrument over the dates of the membership, the
link holds for all of it: a member since 2016 is found in a store whose prices start in 2024. With
none or several the membership is unresolved, and counted: a ticker that another company took after
the member left names nobody.

Where a membership stops (what follows is another one, judged alone)
- At an exit, until the return; the day a reviewed rename takes the ticker or gives it.
- On the day of a row for the symbol, of the page or of the corrections, that finds it a member
  before and after: someone left or came under that ticker. The compositions do not show it (GAS
  passed from Nicor to AGL Resources on one day, inside the index).
Readers resolve a composition on its own date only: each of these days needs one (``cut_days``),
else they keep the earlier company until the next.

Where it goes on
- In the other index, when the symbol was in both on some day. Out of one the day it enters the
  other is not enough: nothing says that it is the same company.
- Through a reviewed rename, once the composition shows it: the old symbol until its day and the
  new one from it are one membership, and what the daily source says of either holds for both.
  When it gives them two instruments, the earlier symbols are unresolved and the current one has
  what is said of itself. A rename that nobody reviewed looks like any replacement: each symbol
  has its own.

What is dated after the last session opened, a rename reviewed ahead or an announced row, says
nothing yet: until that day the ticker is another company's.

What is trusted
- The dates of the daily mapping. A window that opens too early, before its company took the
  ticker (a series fetched from an older date), reaches into the membership of the company
  before: the whole earlier membership follows the error, down to the days the source says
  nothing of. All of it is undone the night the mapping is corrected.
- The silence of the pages. A ticker that changed hands inside the index without a row nor a
  correction is one company here, and so it is again if the page loses its row. ``remove`` and
  ``add`` corrections on that day say otherwise for good, and change no composition.

Two rows never cover one date with two instruments, which every reader refuses: the rows of a
symbol do not overlap, and a replaced one is emptied in the same table. Two consequences for the
caller: the table lands as one batch, and nothing is worked out while an earlier batch of
identifiers waits to be published. A row ``wikipedia:<symbol>`` of another source (``manual``, the
operator's mapping file) wins for that symbol, all of it, as in ``resolve.mapping``; a day inside
a membership where it begins or ends has no composition of its own without the corrections of a
cut."""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from itertools import pairwise
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS
from open_data_store.market.asof import latest

from market_data.compositions.pages import SOURCE, Change
from market_data.compositions.timeline import Correction
from market_data.resolve.mapping import SYMBOL_SCHEME, _is_open, _overlaps, _row

__all__ = ["Links", "cut_days", "link_rows", "spells"]

_Window = tuple[date, date | None]  # [start, end); None: still a member
_Part = tuple[str, date, date | None]  # a symbol over a window


@dataclass(frozen=True)
class Links:
    """``rows``: what the store lacks (``instrument_identifiers``), one batch. ``unresolved``: the
    memberships without instrument, or the part of one that a reviewed row leaves uncovered:
    (symbol, first date, end exclusive or None while a member), those of before and those of
    today. They hold names: private."""

    rows: pa.Table
    unresolved: tuple[_Part, ...]


def _cut(window: _Window, days: Iterable[date]) -> list[_Window]:
    """``window`` in parts, one from each of ``days`` inside it."""
    start, end = window
    inside = sorted(day for day in days if start < day and (end is None or day < end))
    return list(pairwise([start, *inside, end]))


def _renames(corrections: Iterable[Correction], opened: date) -> list[tuple[date, str, str]]:
    """The reviewed renames in force: day, old symbol, new symbol."""
    return [
        (c.effective, c.symbol, c.new_symbol)
        for c in corrections
        if c.action == "rename" and c.effective <= opened
    ]


def _through(
    history: Mapping[date, frozenset[str]], days: list[date], symbol: str, day: date
) -> bool:
    """The index holds ``symbol`` before ``day`` and on it. ``days``: its dates, sorted."""
    before, at = bisect_left(days, day), bisect_right(days, day)
    return before > 0 and symbol in history[days[before - 1]] & history[days[at - 1]]


def _row_cuts(
    compositions: Mapping[str, Mapping[date, frozenset[str]]],
    changes: Mapping[str, Iterable[Change]],
    corrections: Sequence[Correction],
    opened: date,
) -> dict[str, set[date]]:
    """By symbol, the days of the rows (page and corrections) that find it a member of their own
    index before and after."""
    if lacking := sorted(compositions.keys() - changes.keys()):
        raise ValueError(
            f"no page rows for {', '.join(lacking)}: a ticker that changed hands would be linked "
            "to one company all along"
        )
    cuts: dict[str, set[date]] = defaultdict(set)
    for code, history in compositions.items():
        rows = {(c.effective, c.kind, c.symbol) for c in changes[code]}
        mine = [c for c in corrections if c.index_code == code]
        rows -= {(c.effective, c.action.removeprefix("ignore_"), c.symbol) for c in mine}
        rows |= {(c.effective, c.action, c.symbol) for c in mine if c.action in ("add", "remove")}
        days = sorted(history)
        for day, _, symbol in rows:
            if day <= opened and _through(history, days, symbol, day):
                cuts[symbol].add(day)
    return cuts


def cut_days(
    compositions: Mapping[str, Mapping[date, frozenset[str]]],
    changes: Mapping[str, Iterable[Change]],
    corrections: Sequence[Correction] = (),
    *,
    opened: date,
) -> dict[str, frozenset[date]]:
    """By index, the days a ticker passes to another company while the index holds it before and
    after: the composition does not change, its instruments do. Each of these days needs a
    composition of its own, that in force, the same members. Those it has already are given too.

    The arguments are those of ``spells``. A day may come from the other index (its row is on one
    page, both hold the ticker) or from a reviewed rename (two members that exchange tickers)."""
    cuts = _row_cuts(compositions, changes, corrections, opened)
    for day, *symbols in _renames(corrections, opened):
        for symbol in symbols:
            cuts[symbol].add(day)
    return {
        code: frozenset(
            day
            for symbol, days in cuts.items()
            for day in days
            if _through(history, dates, symbol, day)
        )
        for code, history in compositions.items()
        for dates in [sorted(history)]
    }


def spells(
    compositions: Mapping[str, Mapping[date, frozenset[str]]],
    changes: Mapping[str, Iterable[Change]],
    corrections: Sequence[Correction] = (),
    *,
    opened: date,
) -> dict[str, list[tuple[date, date | None]]]:
    """The memberships of each symbol, [start, end), oldest first, from the compositions by index;
    two that touch are two memberships (module docstring).

    ``compositions``: every index of the store at once, with every date it holds. An index left
    out would shorten or end the memberships it gives, and ``link_rows`` would undo their rows.
    ``changes``: the rows of each index's page. An index without them is a ``ValueError``; a page
    that has none is an empty entry. ``corrections``: all of them; the renames are for
    ``link_rows``. A row of the page whose date a correction replaces still counts, unless an
    ``ignore_*`` takes it out. ``opened``: the last session opened at the run's clock."""
    cuts = _row_cuts(compositions, changes, corrections, opened)
    found: dict[str, list[_Window]] = defaultdict(list)
    for history in compositions.values():
        since: dict[str, date] = {}
        for day in sorted(history):
            for symbol in since.keys() - history[day]:
                found[symbol].append((since.pop(symbol), day))
            for symbol in history[day] - since.keys():
                since[symbol] = day
        for symbol, start in since.items():
            found[symbol].append((start, None))

    out: dict[str, list[_Window]] = {}
    for symbol, windows in sorted(found.items()):
        whole: list[_Window] = []
        for start, end in sorted(windows, key=lambda window: window[0]):
            last = whole[-1] if whole else (start, start)
            if last[1] is None:
                break
            if start < last[1]:
                whole[-1] = last[0], None if end is None else max(last[1], end)
            else:
                whole.append((start, end))
        out[symbol] = [part for window in whole for part in _cut(window, cuts.get(symbol, ()))]
    return out


def _memberships(
    found: Mapping[str, Sequence[_Window]], corrections: Iterable[Correction], opened: date
) -> list[list[_Part]]:
    """The windows of ``found`` begun by ``opened``, cut by the reviewed renames; those that a
    rename makes one membership together. It does when the composition shows it: the old symbol
    leaves that day or the new one enters. With both there before and after (a night of conflict),
    the new one may still be the company it was."""
    renames = _renames(corrections, opened)
    cuts: dict[str, set[date]] = defaultdict(set)
    for day, old, new in renames:
        cuts[old].add(day)
        cuts[new].add(day)
    parts = [
        (symbol, *part)
        for symbol, windows in found.items()
        for window in windows
        for part in _cut(window, cuts.get(symbol, ()))
        if part[0] <= opened
    ]
    until = {(symbol, end): (symbol, start, end) for symbol, start, end in parts}
    since = {(symbol, start): (symbol, start, end) for symbol, start, end in parts}
    group = {part: [part] for part in parts}
    for day, old, new in renames:
        a, b = until.get((old, day)), since.get((new, day))
        shown = (old, day) not in since or (new, day) not in until
        if a and b and shown and group[a] is not group[b]:
            whole = group[a] + group[b]
            group |= dict.fromkeys(whole, whole)
    return list({id(together): together for together in group.values()}.values())


def _uncovered(part: _Part, windows: Iterable[_Window]) -> list[_Part]:
    """What ``windows`` leave of ``part``."""
    symbol, start, end = part
    out = []
    for first, stop in sorted(windows, key=lambda window: window[0]):
        if not _overlaps((first, stop), (start, end)):
            continue
        if first > start:
            out.append((symbol, start, first))
        if stop is None:
            return out
        start = max(start, stop)
    return [*out, (symbol, start, end)] if end is None or start < end else out


def _symbol_rows(identifiers: pa.Table, codes: Sequence[str], symbols: Iterable[str]) -> list[dict]:
    """The latest rows of ``<daily>:<symbol>`` for ``symbols`` and of every ``wikipedia:``
    symbol. Filtered in Arrow: a store has some 57,000 rows, an index needs about 1,000."""
    tokens = pa.array([f"{codes[0]}:{symbol}" for symbol in symbols], pa.string())
    value = identifiers["id_value"]
    wanted = pc.or_(pc.is_in(value, value_set=tokens), pc.starts_with(value, f"{codes[1]}:"))
    mine = pc.and_(pc.equal(identifiers["id_scheme"], SYMBOL_SCHEME), wanted)
    names = [*INSTRUMENT_IDENTIFIERS.natural_key, "valid_to", "known_at"]
    rows = identifiers.select(names).filter(mine)
    return latest(rows, INSTRUMENT_IDENTIFIERS.natural_key).to_pylist()


def link_rows(
    spells: Mapping[str, Sequence[tuple[date, date | None]]],
    renames: Sequence[Correction],
    identifiers: pa.Table,
    daily_code: str,
    *,
    opened: date,
    known_at: datetime,
) -> Links:
    """The rows that make ``wikipedia:<symbol>`` name its instrument over each membership of
    ``spells``, and the memberships without one (module docstring).

    ``renames``: the corrections, of every index; only their renames are read. ``identifiers``:
    the ``instrument_identifiers`` rows of the store, any source and vintage. The windows of
    ``<daily_code>:<symbol>`` count whoever wrote them, the reviewed ``manual`` rows included.
    The rows are compared with those published: a right one gives nothing, one no longer right is
    emptied (``valid_to = valid_date``), an end that moves restates its row.

    ``opened``: the last session opened at the run's clock; the renames, the memberships and the
    daily windows that begin after it are not read. ``known_at``: that clock. Not after the row it
    replaces is a ``ValueError``: the publisher would refuse the batch, or the readers keep the
    old row."""
    if known_at.tzinfo is None:
        raise ValueError("known_at must have a timezone")
    daily: dict[str, list[tuple[_Window, str]]] = defaultdict(list)
    reviewed: dict[str, list[_Window]] = defaultdict(list)
    published: dict[tuple[str, date, str], dict[str, Any]] = {}
    for row in _symbol_rows(identifiers, (daily_code, SOURCE), spells):
        code, _, symbol = row["id_value"].partition(":")
        window = row["valid_date"], row["valid_to"]
        if code == SOURCE == row["source_code"]:
            published[symbol, row["valid_date"], row["instrument_id"]] = row
        elif _is_open(row):
            if code == SOURCE:
                reviewed[symbol].append(window)
            elif row["valid_date"] <= opened:
                daily[symbol].append((window, row["instrument_id"]))

    ends: dict[tuple[str, date, str], date | None] = {}
    unresolved: list[_Part] = []
    for parts in _memberships(spells, renames, opened):
        named = {
            (symbol, start, end): {
                instrument
                for window, instrument in daily[symbol]
                if _overlaps(window, (start, end))
            }
            for symbol, start, end in parts
        }
        together = set().union(*named.values())
        for part, alone in named.items():
            symbol, start, end = part
            if symbol in reviewed:
                left = _uncovered(part, reviewed[symbol])
                unresolved += [gap for gap in left if gap[1] <= opened]
                continue
            told = alone if len(together) > 1 and end is None else together
            if len(told) == 1:
                ends[symbol, start, *told] = end
            else:
                unresolved.append(part)

    for key, row in published.items():
        if key not in ends and _is_open(row):
            ends[key] = row["valid_date"]
    rows = []
    for (symbol, start, instrument), end in sorted(ends.items(), key=lambda item: item[0]):
        old = published.get((symbol, start, instrument))
        if old and old["valid_to"] == end:
            continue
        if old and old["known_at"] >= known_at:
            raise ValueError(
                f"known_at, {known_at.isoformat()}, is not after the published row it replaces, "
                f"known at {old['known_at'].isoformat()}: a link needs the run's clock"
            )
        token = f"{SOURCE}:{symbol}"
        rows.append(_row(instrument, SYMBOL_SCHEME, token, start, end, SOURCE, known_at))
    return Links(
        rows=pa.Table.from_pylist(rows, schema=INSTRUMENT_IDENTIFIERS.schema),
        unresolved=tuple(sorted(unresolved, key=lambda part: part[:2])),
    )
