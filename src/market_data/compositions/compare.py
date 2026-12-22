"""Wikipedia's compositions against those of a file source (an export of the operator), date by date
and by instrument (no I/O).

Each composition of a file source is compared with the one of Wikipedia in force that day. Two
members are the same when they name one instrument. A company that left the index before the first
prices of the daily source has no instrument on Wikipedia's side, while the file source names one:
such a symbol is paired with a member of the file that carries its ticker (the published ``ticker``
rows of its instrument), or the ticker it took later (the reviewed renames), and the pairs are
counted. Two members that name two instruments are never paired, whatever their tickers: that is a
wrong link, the first thing to look for.

What is left differs: a member replaced by another counts twice, one on each side. A member of the
file without instrument may be any of Wikipedia's that is left: the two count once."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence, Set
from dataclasses import dataclass, field
from datetime import date
from statistics import median_high
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.contracts.standard.market import INDEX_SNAPSHOTS, INSTRUMENT_IDENTIFIERS
from open_data_store.market._mapping import resolve, symbol_mappings, symbol_token
from open_data_store.market.asof import latest
from open_data_store.market.membership import DEFAULT_STALENESS_DAYS

from market_data.compositions.pages import SOURCE
from market_data.compositions.timeline import Correction
from market_data.resolve.mapping import _is_open, _norm_ticker

__all__ = ["Compared", "compare", "counts_by_year", "tickers"]

_TICKER = "ticker"  # the scheme of an instrument's ticker in ``instrument_identifiers``


@dataclass(frozen=True)
class Compared:
    """One composition of a file source. It holds names: private."""

    source: str
    day: date
    compared: bool = True  # False: Wikipedia has no composition in force that day
    only_file: tuple[str, ...] = ()  # instruments
    unnamed: tuple[str, ...] = ()  # the file's tokens without instrument
    only_wikipedia: tuple[str, ...] = ()  # symbols
    by_ticker: tuple[tuple[str, str], ...] = field(default=(), repr=False)  # symbol, instrument

    @property
    def differing(self) -> int:
        return len(self.only_file) + max(len(self.unnamed), len(self.only_wikipedia))


def _file_members(
    snapshots: pa.Table, index_code: str, codes: Sequence[str], first: date, last: date
) -> dict[tuple[date, str], list[str]]:
    """The members of each composition of ``codes`` from ``first`` to ``last``: (day, source) ->
    its tokens."""
    day = snapshots["valid_date"]
    mine = pc.and_(
        pc.and_(
            pc.equal(snapshots["index_code"], index_code),
            pc.is_in(snapshots["source_code"], value_set=pa.array(list(codes), pa.string())),
        ),
        pc.and_(pc.greater_equal(day, first), pc.less_equal(day, last)),
    )
    rows = latest(snapshots.filter(mine), INDEX_SNAPSHOTS.natural_key)
    names = ("valid_date", "source_code", "source_symbol", "is_member")
    out: dict[tuple[date, str], list[str]] = defaultdict(list)
    for on, code, token, member in zip(*(rows[name].to_pylist() for name in names), strict=True):
        out[on, code].extend([token] if member else [])
    return dict(sorted(out.items()))


def tickers(identifiers: pa.Table) -> dict[str, set[str]]:
    """Instrument -> its published tickers, of any date and source."""
    rows = identifiers.filter(pc.equal(identifiers["id_scheme"], _TICKER))
    out: dict[str, set[str]] = defaultdict(set)
    for row in latest(rows, INSTRUMENT_IDENTIFIERS.natural_key).to_pylist():
        if _is_open(row):
            out[row["instrument_id"]].add(_norm_ticker(row["id_value"]))
    return out


def _names(symbol: str, day: date, renames: Iterable[Correction]) -> list[str]:
    """The tickers of the company that has ``symbol`` on ``day``, from that day on, the last one
    first. ``renames``: by date, of every index: a company has one ticker in all of them."""
    names = [symbol]
    for c in renames:
        if c.effective > day and c.symbol == names[-1]:
            names.append(c.new_symbol)
            day = c.effective  # another company may take the ticker it left, that very day
    return [_norm_ticker(name) for name in reversed(names)]


def _pairs(
    symbols: Mapping[str, Sequence[str]], instruments: Set[str], named: Mapping[str, Set[str]]
) -> dict[str, str]:
    """Symbol -> the instrument that carries its ticker, each used once. ``symbols``: with their
    names, the last one first: a file knows a company by its last ticker, so every symbol is looked
    up by it before any is by an older one (class A of Under Armour was ``UA`` before class C
    was)."""
    found: dict[str, str] = {}
    free = defaultdict(set)
    for instrument in instruments:
        for name in named.get(instrument, ()):
            free[name].add(instrument)
    for rank in range(max(map(len, symbols.values()), default=0)):
        for symbol, names in sorted(symbols.items()):
            if symbol in found or rank >= len(names):
                continue
            if left := free[names[rank]] - set(found.values()):
                found[symbol] = min(left)
    return found


def compare(
    index_code: str,
    held: Mapping[date, frozenset[str]],
    snapshots: pa.Table,
    identifiers: pa.Table,
    corrections: Iterable[Correction],
    codes: Sequence[str],
    *,
    first: date,
    last: date,
) -> list[Compared]:
    """Every composition of the file sources ``codes`` from ``first`` to ``last``, by date.

    ``held``: Wikipedia's compositions; the one in force is the newest of the last
    ``DEFAULT_STALENESS_DAYS`` days, as for the readers of the store, and its symbols are resolved
    on its own date. ``snapshots``: the store's. ``identifiers``: the store's, with the
    ``wikipedia:`` rows that belong to ``held``."""
    mappings, named = symbol_mappings(identifiers), tickers(identifiers)
    renames = [c for c in corrections if c.action == "rename"]
    renames.sort(key=lambda c: c.effective)
    out = []
    for (day, code), tokens in _file_members(snapshots, index_code, codes, first, last).items():
        in_force = max((d for d in held if d <= day), default=None)
        if in_force is None or (day - in_force).days >= DEFAULT_STALENESS_DAYS:
            out.append(Compared(code, day, compared=False))
            continue
        ours = {s: resolve(mappings, symbol_token(SOURCE, s), in_force) for s in held[in_force]}
        theirs = {token: resolve(mappings, symbol_token(code, token), day) for token in tokens}
        both = set(ours.values()) & set(theirs.values()) - {None}
        unnamed = tuple(sorted(token for token, held_by in theirs.items() if held_by is None))
        only_file = set(theirs.values()) - both - {None}
        only_wikipedia = {symbol for symbol, held_by in ours.items() if held_by not in both}
        unknown = {s: _names(s, day, renames) for s in only_wikipedia if ours[s] is None}
        pairs = _pairs(unknown, only_file, named)
        only_file -= set(pairs.values())
        only_wikipedia -= pairs.keys()
        differ = tuple(sorted(only_file)), unnamed, tuple(sorted(only_wikipedia))
        out.append(Compared(code, day, True, *differ, tuple(sorted(pairs.items()))))
    return out


def counts_by_year(days: Iterable[Compared]) -> dict[str, dict[str, Any]]:
    """Year -> counts, no name: the compositions compared and those that could not be, the
    differing members of a composition (the median, the higher of the two middle ones, and the
    most), their sums on each side, and the most in one composition of the file's members without
    instrument and of the pairs made by ticker."""
    years: dict[int, list[Compared]] = defaultdict(list)
    for each in days:
        years[each.day.year].append(each)
    out = {}
    for year, all_of_it in sorted(years.items()):
        done = [each for each in all_of_it if each.compared]
        differing = [each.differing for each in done] or [0]
        out[str(year)] = {
            "compared": len(done),
            "not_compared": len(all_of_it) - len(done),
            "median": median_high(differing),
            "most": max(differing),
            "only_file": sum(len(each.only_file) for each in done),
            "only_wikipedia": sum(len(each.only_wikipedia) for each in done),
            "unnamed": max((len(each.unnamed) for each in done), default=0),
            "by_ticker": max((len(each.by_ticker) for each in done), default=0),
        }
    return out
