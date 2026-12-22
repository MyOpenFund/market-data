"""From index symbol to instrument (chantier 7, task 5).

Lower-case names are instruments, upper-case ones tickers. ``Nights`` lands what ``link_rows``
gives in a store, checked by the publisher's rules, and reads the compositions back through
``open_data_store.market._mapping``, which raises when two rows name two instruments on a date. As
the readers of the store do, it resolves a symbol on the date of the composition in force."""

import random
import tracemalloc
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from open_data_store.contracts.standard.market import (
    INDEX_CHANGES,
    INDEX_SNAPSHOTS,
    INSTRUMENT_IDENTIFIERS,
)
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.market._mapping import resolve, symbol_mappings
from open_data_store.market.membership import membership_intervals, unresolved_members
from open_data_store.publisher import approve_contract
from open_data_store.sources import discover_sources, sources_table
from test_compositions_rows import Lake, Memory, utc
from test_compositions_timeline import SPX, real

from market_data.compositions.links import Links, cut_days, link_rows, spells
from market_data.compositions.pages import Change
from market_data.compositions.rows import Known, change_rows, known_for, snapshot_rows
from market_data.compositions.timeline import Correction, first_build, load_corrections
from market_data.resolve.mapping import MANUAL_SCHEMA, SPAN_SCHEMA, build_mapping

NIGHT = utc("2026-12-22T03:30")
LOADED = utc("2026-12-01T06:00")


def on(text: str | None) -> date | None:
    return date.fromisoformat(text) if text else None


def index(text: dict[str, str]) -> dict[date, frozenset[str]]:
    return {on(day): frozenset(symbols.split()) for day, symbols in text.items()}


def mapped(*lines: str, source: str = "massive", at: datetime = LOADED) -> pa.Table:
    """ "X new 2024-01-02 2026-05-01": the daily source's ticker X is ``new`` over those dates (no
    end: open). ``source``: who says it. "wikipedia:X …" is a row for that token instead."""
    rows = []
    for line in lines:
        symbol, instrument, start, *end = line.split()
        rows.append(
            {
                "instrument_id": instrument,
                "id_scheme": "source_symbol",
                "id_value": symbol if ":" in symbol else f"massive:{symbol}",
                "valid_to": on(*end) if end else None,
                "link_reason": "manual" if source == "manual" else None,
                "known_at_basis": "load_time",
                "valid_date": on(start),
                "known_at": at,
                "known_at_kind": "collected",
                "source_code": source,
                "source_doc_id": None,
            }
        )
    return pa.Table.from_pylist(rows, schema=INSTRUMENT_IDENTIFIERS.schema)


def rename(day: str, old: str, new: str, code: str = "SPX") -> Correction:
    return Correction(code, on(day), "rename", old, new, "https://example.com/notice")


def fix(day: str, action: str, symbol: str, code: str = "SPX") -> Correction:
    return Correction(code, on(day), action, symbol, None, "https://example.com/notice")


def text(*window: date | None) -> str:
    return " ".join(str(day) for day in window if day)


def said(rows: pa.Table) -> set[str]:
    """The rows as ``mapped`` writes them, without the ``wikipedia:`` of their ticker."""
    return {
        f"{r['id_value'].removeprefix('wikipedia:')} {r['instrument_id']} "
        + text(r["valid_date"], r["valid_to"])
        for r in rows.to_pylist()
    }


def missing(links: Links) -> list[str]:
    return [f"{symbol} {text(start, end)}" for symbol, start, end in links.unresolved]


def session(at: datetime) -> date:
    """The last session opened at ``at``, weekends apart."""
    return (at - timedelta(hours=14, minutes=30)).date()


def in_force(history, day: date) -> date:
    return max(d for d in history if d <= day)


def link(found, table: pa.Table, code: str = "massive", at: datetime = NIGHT) -> Links:
    return link_rows(found, (), table, code, opened=session(at), known_at=at)


class Nights:
    """``held``: the compositions of the last night, with those that the cut days ask for."""

    def __init__(self, store=None) -> None:
        self.store = store or Memory()
        if store is None:
            self.store.tables[INSTRUMENT_IDENTIFIERS] = INSTRUMENT_IDENTIFIERS.schema.empty_table()

    def daily(self, *lines: str, at: datetime = LOADED, source: str = "massive") -> None:
        self.store.land(INSTRUMENT_IDENTIFIERS, mapped(*lines, at=at, source=source), at)

    def link(self, compositions, at: datetime = NIGHT, renames=(), changes=None) -> Links:
        """One night, its rows landed; the same night again has nothing to say."""
        given = compositions, dict.fromkeys(compositions, ()) | (changes or {}), renames
        opened = session(at)

        def run(at: datetime) -> Links:
            have = self.store.read(INSTRUMENT_IDENTIFIERS)
            found = spells(*given, opened=opened)
            return link_rows(found, renames, have, "massive", opened=opened, known_at=at)

        links = run(at)
        assert links.rows.schema == INSTRUMENT_IDENTIFIERS.schema
        if links.rows.num_rows:
            landed = self.store.land(INSTRUMENT_IDENTIFIERS, links.rows, at)
            assert landed == links.rows.num_rows
        again = run(at + timedelta(minutes=1))
        assert (again.rows.num_rows, again.unresolved) == (0, links.unresolved)

        cuts = cut_days(*given, opened=opened)
        assert (
            cuts.keys() == compositions.keys()
            and max(set().union(*cuts.values(), {opened})) == opened
        )
        self.held = {
            code: history | {day: history[in_force(history, day)] for day in cuts[code]}
            for code, history in compositions.items()
        }
        self.check(links, opened)
        return links

    def check(self, links: Links, opened: date) -> None:
        """Around every date of a composition or of a link, what a reader says is what the links
        say of that very day, and the unresolved are the members without instrument."""
        mappings = symbol_mappings(self.store.read(INSTRUMENT_IDENTIFIERS))
        dates = {day for history in self.held.values() for day in history}
        dates |= {day for rows in mappings.values() for row in rows for day in row[:2] if day}
        near = sorted({day + timedelta(days=n) for day in dates for n in (-1, 0, 1)})
        for code, history in self.held.items():
            days = [day for day in near if min(history) <= day <= opened]
            for day, symbol, who in self.read_back({code: history}, days):
                on_the_day = resolve(mappings, f"wikipedia:{symbol}", day)
                assert who == on_the_day, (code, day, symbol)
                missed = [
                    part
                    for part in links.unresolved
                    if part[0] == symbol and part[1] <= day and (part[2] is None or day < part[2])
                ]
                assert len(missed) == (who is None), (code, day, symbol)

    def read_back(self, compositions, days=None) -> list[tuple[date, str, str | None]]:
        """The members on each of ``days`` (each date of a composition when not given), as the
        readers of the store resolve them."""
        mappings = symbol_mappings(self.store.read(INSTRUMENT_IDENTIFIERS))
        return [
            (day, symbol, resolve(mappings, f"wikipedia:{symbol}", when))
            for history in compositions.values()
            for day in (days or history)
            if day >= min(history)
            for when in [in_force(history, day)]
            for symbol in sorted(history[when])
        ]


def linked(compositions, *daily: str, renames=(), changes=None, manual=()):
    """The first night on a store that has the daily mapping only: its rows, its unresolved."""
    nights = Nights()
    if daily:
        nights.daily(*daily)
    if manual:
        nights.daily(*manual, source="manual")
    links = nights.link(compositions, renames=renames, changes=changes)
    return said(links.rows), missing(links)


# --- spells ---------------------------------------------------------------------------------------

EMPTY = {"SPX": (), "NDX": ()}


def alone(compositions):
    """The memberships when the pages have no row about them."""
    return spells(compositions, EMPTY, opened=session(NIGHT))


@pytest.mark.parametrize(
    ("spx", "ndx", "expected"),
    [
        # in both, from different dates; leaves one, stays in the other
        ({"2018-06-20": "X"}, {"2015-01-02": "X"}, ["2015-01-02"]),
        ({"2015-01-02": "X", "2019-06-03": "A"}, {"2017-01-03": "X"}, ["2015-01-02"]),
        ({"2015-01-02": "X"}, {"2015-01-02": "X", "2019-06-03": "A"}, ["2015-01-02"]),
        # one within the other
        (
            {"2015-01-02": "X", "2020-01-02": "A"},
            {"2016-01-04": "X", "2018-01-02": "A"},
            ["2015-01-02 2020-01-02"],
        ),
        # one ends the day the other begins; a day in both; a day apart
        (
            {"2015-01-02": "X", "2019-06-03": "A"},
            {"2019-06-03": "X", "2020-01-02": "A"},
            ["2015-01-02 2019-06-03", "2019-06-03 2020-01-02"],
        ),
        (
            {"2015-01-02": "X", "2019-06-04": "A"},
            {"2019-06-03": "X", "2020-01-02": "A"},
            ["2015-01-02 2020-01-02"],
        ),
        (
            {"2015-01-02": "X", "2019-06-03": "A"},
            {"2019-06-04": "X"},
            ["2015-01-02 2019-06-03", "2019-06-04"],
        ),
        # an exit and a return; dates that change nothing for X
        (
            {"2015-01-02": "X", "2016-01-04": "X A", "2019-06-03": "A", "2022-03-01": "A X"},
            {},
            ["2015-01-02 2019-06-03", "2022-03-01"],
        ),
        ({"2022-03-01": "A X", "2019-06-03": "A", "2015-01-02": "X"}, {}, None),  # any order
    ],
)
def test_spells(spx, ndx, expected):
    found = spells({"SPX": index(spx), "NDX": index(ndx)}, EMPTY, opened=session(NIGHT))
    expected = expected or ["2015-01-02 2019-06-03", "2022-03-01"]
    assert [text(*window) for window in found["X"]] == expected


def test_spells_of_nothing():
    assert spells({}, {}, opened=session(NIGHT)) == {}
    assert spells({"SPX": {}}, EMPTY, opened=session(NIGHT)) == {}
    assert cut_days({"SPX": {}}, EMPTY, opened=session(NIGHT)) == {"SPX": frozenset()}


def test_the_rows_of_every_page_are_needed():
    """Without them, GAS is AGL Resources since 2010 and nothing says it."""
    compositions = {"SPX": index({"2016-01-04": "X"}), "NDX": index({"2016-01-04": "X"})}
    for give in (spells, cut_days):
        with pytest.raises(ValueError, match="NDX"):
            give(compositions, {"SPX": ()}, opened=session(NIGHT))


# --- the rule -------------------------------------------------------------------------------------


def test_a_member_since_2016_is_found_in_a_store_that_starts_in_2024():
    got = linked({"SPX": index({"2016-01-04": "X"})}, "X x 2024-01-02 2026-12-19")
    assert got == ({"X x 2016-01-04"}, [])


@pytest.mark.parametrize(
    "daily",
    [
        "X other 2022-03-01",  # taken two years and a half after the exit
        "X other 2024-01-02",  # the ticker of another company since the first price
        "X other 2019-06-03",  # the very day of the exit
        "X other 2010-01-04 2016-01-04",  # another company before, until the day of the entry
    ],
)
def test_a_ticker_of_another_company_outside_the_membership(daily):
    compositions = {"SPX": index({"2016-01-04": "X A", "2019-06-03": "A"})}
    assert linked(compositions, daily, "A a 2024-01-02") == (
        {"A a 2016-01-04"},
        ["X 2016-01-04 2019-06-03"],
    )


def test_two_memberships_of_one_ticker_are_two_questions():
    compositions = {"SPX": index({"2016-01-04": "X A", "2019-06-03": "A", "2025-03-24": "A X"})}
    rows, unresolved = linked(compositions, "X new 2024-01-02")
    assert rows == {"X new 2025-03-24"} and "X 2016-01-04 2019-06-03" in unresolved
    rows, _ = linked(compositions, "X old 2016-01-04 2019-06-10", "X new 2024-01-02")
    assert rows == {"X old 2016-01-04 2019-06-03", "X new 2025-03-24"}


def test_two_instruments_in_one_membership():
    compositions = {"SPX": index({"2016-01-04": "X"})}
    daily = "X x 2018-01-02 2020-05-01", "X other 2020-05-01"
    assert linked(compositions, *daily) == (set(), ["X 2016-01-04"])


def test_several_windows_of_one_instrument():
    """Two venues with a gap between them, and a window emptied by the mapper."""
    compositions = {"SPX": index({"2016-01-04": "X"})}
    daily = "X x 2018-01-02 2020-05-01", "X x 2020-09-01", "X other 2019-01-02 2019-01-02"
    assert linked(compositions, *daily) == ({"X x 2016-01-04"}, [])


def test_a_member_of_both_indices_has_one_row():
    compositions = {
        "SPX": index({"2015-01-02": "A X", "2025-06-23": "A"}),
        "NDX": index({"2018-12-24": "X"}),
    }
    rows, unresolved = linked(compositions, "X x 2024-01-02", "A a 2024-01-02")
    assert (rows, unresolved) == ({"A a 2015-01-02", "X x 2015-01-02"}, [])


def test_reviewed_rows_of_the_daily_mapping_are_followed():
    """The rows ``manual`` keyed ``massive:<ticker>``: open, closed at a date, emptied."""
    compositions = {"SPX": index({"2016-01-04": "BRK.B GONE LEFT", "2026-12-02": "BRK.B LEFT"})}
    manual = (
        "BRK.B b 2026-11-27",
        "GONE g 2026-11-27 2026-12-19",
        "LEFT l 2026-11-27 2026-11-27",
    )
    assert linked(compositions, manual=manual) == (
        {"BRK.B b 2016-01-04", "GONE g 2016-01-04 2026-12-02"},
        ["LEFT 2016-01-04"],
    )


def test_other_rows_of_the_store_say_nothing():
    compositions = {"SPX": index({"2016-01-04": "X"})}
    other = mapped("tiingo:X t 2020-01-02", source="tiingo").to_pylist()
    other += [r | {"id_scheme": "ticker"} for r in mapped("X t 2020-01-02").to_pylist()]
    other += mapped("XY t 2020-01-02").to_pylist()
    table = pa.Table.from_pylist(other, schema=INSTRUMENT_IDENTIFIERS.schema)
    links = link(alone(compositions), table)
    assert (links.rows.num_rows, missing(links)) == (0, ["X 2016-01-04"])
    links = link(alone(compositions), table, "tiingo")
    assert said(links.rows) == {"X t 2016-01-04"}


# --- share classes --------------------------------------------------------------------------------


def test_share_classes_stay_apart():
    compositions = {"SPX": index({"2016-01-04": "BF.B BRK.B GOOG GOOGL"})}
    daily = "BRK.B brk-b 2024-01-02", "BRK.A brk-a 2024-01-02", "GOOGL goog-a 2024-01-02"
    assert linked(compositions, *daily) == (
        {"BRK.B brk-b 2016-01-04", "GOOGL goog-a 2016-01-04"},
        ["BF.B 2016-01-04", "GOOG 2016-01-04"],
    )


CLASSES = {"SPX": index({"2015-01-02": "UA", "2016-04-08": "UA UA.C", "2016-12-07": "UA UAA"})}


def test_a_ticker_that_goes_to_another_class_the_same_day():
    """UA became UAA and UA.C became UA: the index holds UA on both sides of the day."""
    renames = rename("2016-12-07", "UA", "UAA"), rename("2016-12-07", "UA.C", "UA")
    daily = "UAA a 2024-01-02", "UA c 2024-01-02"
    assert linked(CLASSES, *daily, renames=renames) == (
        {
            "UA a 2015-01-02 2016-12-07",
            "UA.C c 2016-04-08 2016-12-07",
            "UA c 2016-12-07",
            "UAA a 2016-12-07",
        },
        [],
    )
    # one of the two renames is enough to know that UA is not one share all along
    for given, unresolved in (
        (renames[:1], ["UA.C 2016-04-08 2016-12-07"]),
        (renames[1:], ["UA 2015-01-02 2016-12-07"]),
    ):
        rows, left = linked(CLASSES, *daily, renames=given)
        assert "UA c 2015-01-02" not in rows and left == unresolved


@pytest.mark.parametrize("how", ["page", "review", "page and review", "exit only", "entry only"])
def test_a_ticker_that_goes_to_another_company_the_same_day(how):
    """GAS left with Nicor and came with AGL Resources on 2011-12-12 (two rows of the real page):
    the compositions hold it throughout, only the rows say that they are two."""
    compositions = {"SPX": index({"2010-01-04": "GAS A", "2016-07-01": "A"})}
    daily = "GAS agl 2015-01-02 2016-07-01", "A a 2015-01-02"
    page = Change(on("2011-12-12"), "add", "GAS"), Change(on("2011-12-12"), "remove", "GAS")
    review = fix("2011-12-12", "add", "GAS"), fix("2011-12-12", "remove", "GAS")
    given = {
        "page": {"changes": {"SPX": page}},
        "review": {"renames": review},
        "page and review": {"changes": {"SPX": page[1:]}, "renames": review[:1]},
        "exit only": {"changes": {"SPX": page[1:]}},
        "entry only": {"changes": {"SPX": page[:1]}},
    }[how]
    assert linked(compositions, *daily, **given) == (
        {"A a 2010-01-04", "GAS agl 2011-12-12 2016-07-01"},
        ["GAS 2010-01-04 2011-12-12"],
    )


def test_a_cut_that_the_page_loses_is_kept_by_the_corrections():
    compositions = {"SPX": index({"2010-01-04": "GAS", "2016-07-01": "A"})}
    nights, day = Nights(), "2011-12-12"
    nights.daily("GAS agl 2013-01-02 2016-07-01", "A a 2013-01-02")
    page = {"SPX": (Change(on(day), "remove", "GAS"),)}
    review = fix(day, "remove", "GAS"), fix(day, "add", "GAS")
    first = nights.link(compositions, renames=review, changes=page)
    assert missing(first) == ["GAS 2010-01-04 2011-12-12"]
    assert nights.link(compositions, later(24), renames=review).rows.num_rows == 0


def members_by_day(compositions, identifiers: pa.Table, code: str, days) -> dict[str, set[str]]:
    """The instruments in the index on each of ``days``, by ``membership_intervals``."""

    def known(day: date) -> Known:
        at = datetime(day.year, day.month, day.day, 14, 30, tzinfo=UTC)
        return Known(at, "published", "effective_date")

    table = snapshot_rows(code, compositions[code], None, known=known, fetched_at=NIGHT)
    spans = membership_intervals(table, identifiers, index_code=code, as_of=NIGHT).to_pylist()
    return {
        str(day): {
            r["instrument_id"]
            for r in spans
            if r["valid_from"] <= day and (r["valid_to"] is None or day < r["valid_to"])
        }
        for day in days
    }


@pytest.mark.parametrize("how", ["page", "other page", "exchange"])
def test_the_readers_change_company_on_the_day_itself(how):
    """GAS is Nicor until Friday 2011-12-09 and AGL Resources from Monday the 12th; the index has
    a composition on the 1st and on the 30th only. Read on every day of the month."""
    held = index({"2011-12-01": "GAS A", "2011-12-30": "GAS A B"})
    compositions = {"SPX": held, "NDX": index({"2011-12-01": "GAS", "2011-12-30": "GAS B"})}
    day = on("2011-12-12")
    page = Change(day, "add", "GAS"), Change(day, "remove", "GAS")
    given = {
        "page": {"changes": {"SPX": page, "NDX": page}},
        "other page": {"changes": {"SPX": page}},
        "exchange": {"renames": (rename(str(day), "GAS", "A"), rename(str(day), "A", "GAS"))},
    }[how]
    before, after = ("nicor", "agl") if how != "exchange" else ("nicor", "a")
    nights = Nights()
    if how == "exchange":
        daily = "GAS nicor 2010-01-04 2011-12-12", "GAS a 2011-12-12"
        nights.daily(*daily, "A a 2010-01-04 2011-12-12", "A nicor 2011-12-12", "B b 2010-01-04")
    else:
        nights.daily("GAS nicor 2010-01-04 2011-12-12", "GAS agl 2011-12-12")
        nights.daily("A a 2010-01-04", "B b 2010-01-04", at=later(-1))
    nights.link(compositions, **given)
    assert {code: sorted(set(nights.held[code]) - set(held)) for code in nights.held} == {
        "SPX": [day],
        "NDX": [day],
    }
    days = [on("2011-12-01") + timedelta(days=n) for n in range(29)]
    table = nights.store.read(INSTRUMENT_IDENTIFIERS)
    got = members_by_day(nights.held, table, "NDX", days)
    assert got == {str(d): {before if d < day else after} for d in days}
    both = {"nicor", "a"} if how == "exchange" else None
    got = members_by_day(nights.held, table, "SPX", days)
    assert got == {str(d): both or {"a", before if d < day else after} for d in days}


def rows(day: str, *kinds: str) -> tuple[Change, ...]:
    return tuple(Change(on(day), kind, "X") for kind in kinds)


@pytest.mark.parametrize(
    ("changes", "review"),
    [
        # its entry in one index, a member of the other since before
        ({"SPX": rows("2018-06-20", "add")}, ()),
        # before the first composition, or on its day
        ({"NDX": rows("2015-06-01", "remove") + rows("2016-01-04", "add")}, ()),
        # rows that the review calls wrong
        (
            {"NDX": rows("2019-06-03", "add", "remove")},
            (
                fix("2019-06-03", "ignore_add", "X", "NDX"),
                fix("2019-06-03", "ignore_remove", "X", "NDX"),
            ),
        ),
    ],
)
def test_rows_that_do_not_stop_a_membership(changes, review):
    compositions = {
        "SPX": index({"2016-01-04": "A", "2018-06-20": "A X", "2026-12-21": "A X"}),
        "NDX": index({"2016-01-04": "X", "2026-12-21": "X B"}),
    }
    links, unresolved = linked(compositions, "X x 2024-01-02", changes=changes, renames=review)
    assert links == {"X x 2016-01-04"} and unresolved == ["A 2016-01-04", "B 2026-12-21"]


def test_what_is_announced_says_nothing_yet():
    """Out of the Nasdaq-100 on 12-28, still in the S&P 500; and GAS taken over next week."""
    compositions = {"SPX": index({"2016-01-04": "X"}), "NDX": index({"2016-01-04": "X"})}
    changes = {"NDX": rows("2026-12-28", "remove"), "SPX": rows("2026-12-28", "add", "remove")}
    assert linked(compositions, "X x 2024-01-02", changes=changes) == ({"X x 2016-01-04"}, [])
    days = cut_days(compositions, changes, opened=on("2026-12-24"))
    assert days == {"SPX": frozenset(), "NDX": frozenset()}
    days = cut_days(compositions, changes, opened=on("2026-12-28"))
    assert days == dict.fromkeys(compositions, frozenset({on("2026-12-28")}))
    # an exchange of two tickers, where the index holds them only
    review = rename("2026-12-21", "X", "Y"), rename("2026-12-21", "Y", "X")
    compositions = {"SPX": index({"2016-01-04": "X Y"}), "NDX": index({"2016-01-04": "A"})}
    days = cut_days(compositions, EMPTY, review, opened=on("2026-12-21"))
    assert days == {"SPX": frozenset({on("2026-12-21")}), "NDX": frozenset()}
    # a membership after the last session opened
    links = link({"X": [(on("2026-12-22"), None)]}, mapped("X x 2024-01-02"))
    assert (links.rows.num_rows, links.unresolved) == (0, ())
    # a daily window that a reviewed row opens ahead of its day
    compositions = {"SPX": index({"2016-01-04": "X"})}
    assert linked(compositions, "X x 2024-01-02 2026-12-28", manual=["X y 2026-12-28"]) == (
        {"X x 2016-01-04"},
        [],
    )


def test_a_row_is_wrong_for_its_own_index_only():
    compositions = {"SPX": index({"2016-01-04": "X"}), "NDX": index({"2016-01-04": "A"})}
    review = [fix("2019-06-03", "ignore_remove", "X", "NDX")]
    changes = {"SPX": rows("2019-06-03", "remove")}
    links, unresolved = linked(compositions, "X x 2024-01-02", changes=changes, renames=review)
    assert links == {"X x 2019-06-03"} and "X 2016-01-04 2019-06-03" in unresolved


def test_out_of_one_index_and_into_the_other_on_one_day():
    """It may be the same company, or the one that took its ticker: nothing says which."""
    compositions = {
        "SPX": index({"2016-01-04": "X A", "2019-06-03": "A"}),
        "NDX": index({"2016-01-04": "A", "2019-06-03": "A X"}),
    }
    assert linked(compositions, "X x 2024-01-02", "A a 2024-01-02") == (
        {"X x 2019-06-03", "A a 2016-01-04"},
        ["X 2016-01-04 2019-06-03"],
    )


# --- renames --------------------------------------------------------------------------------------

RENAMED = {"SPX": index({"2016-01-04": "OLD A", "2024-03-25": "NEW A"})}
CHAIN = {"SPX": index({"2016-01-04": "ONE", "2020-01-06": "TWO", "2024-03-25": "THREE"})}


def test_a_reviewed_rename_is_one_membership():
    review = [rename("2024-03-25", "OLD", "NEW")]
    both = {"OLD x 2016-01-04 2024-03-25", "NEW x 2024-03-25"}
    for daily in (
        ["NEW x 2024-05-01"],  # the prices start after it
        ["OLD x 2024-01-02 2024-03-25"],  # the new ticker is not mapped yet
        ["OLD x 2024-01-02 2024-03-25", "NEW x 2024-03-25"],
        ["NEW x 2024-05-01", "OLD other 2025-01-02"],  # the old ticker has a new owner
        ["NEW x 2024-05-01", "NEW other 2018-01-02 2023-01-03"],  # the new one had another
    ):
        assert linked(RENAMED, *daily, renames=review) == (both, ["A 2016-01-04"]), daily


def test_a_rename_that_the_daily_source_contradicts():
    """Two instruments in one membership: the current symbol has what is said of itself, which of
    the two the earlier one was is not known."""
    daily = "OLD other 2024-01-02", "NEW x 2024-03-25"
    review = [rename("2024-03-25", "OLD", "NEW")]
    unresolved = ["A 2016-01-04", "OLD 2016-01-04 2024-03-25"]
    assert linked(RENAMED, *daily, renames=review) == ({"NEW x 2024-03-25"}, unresolved)
    # nothing or two for the current one alone: it is not known either
    for daily in (
        ("ONE x 2018-01-02 2020-01-06", "TWO y 2023-01-03"),
        ("ONE x 2018-01-02 2020-01-06", "THREE x 2024-04-01 2024-05-01", "THREE y 2024-05-01"),
    ):
        review = rename("2024-03-25", "TWO", "THREE"), rename("2020-01-06", "ONE", "TWO")
        rows, unresolved = linked(CHAIN, *daily, renames=review)
        assert not rows and len(unresolved) == 3


def test_a_rename_reviewed_before_its_day():
    """NEW entered today and will be X on 12-28; until then X is another member."""
    compositions = {"SPX": index({"2026-11-03": "X A", "2026-12-21": "X A NEW"})}
    review = rename("2026-12-28", "NEW", "X"), rename("2026-12-28", "X", "XOLD")
    for given in (review, review[:1]):
        nights = Nights()
        nights.daily("X other 2026-11-02", "A a 2026-11-02")
        links = nights.link(compositions, renames=given)
        assert (said(links.rows), missing(links)) == (
            {"X other 2026-11-03", "A a 2026-11-03"},
            ["NEW 2026-12-21"],
        )
    # its day: the ticker goes from one to the other, whose own is known at last
    nights.daily("X other 2026-11-02 2026-12-28", "X n 2026-12-28", at=utc("2026-12-29T02:00"))
    nights.daily("XOLD other 2026-12-28", at=utc("2026-12-29T02:00"), source="manual")
    compositions["SPX"] |= index({"2026-12-28": "XOLD A X"})
    links = nights.link(compositions, utc("2026-12-29T03:30"), renames=review)
    assert said(links.rows) == {
        "NEW n 2026-12-21 2026-12-28",
        "X n 2026-12-28",
        "X other 2026-11-03 2026-12-28",
        "XOLD other 2026-12-28",
    }


@pytest.mark.parametrize("page", [(), ("remove NEW", "add X"), ("remove NEW",), ("add X",)])
def test_a_rename_in_force_that_the_composition_does_not_show(page):
    """A night of conflict: NEW is X since today, the composition still has both, and so has the
    daily mapping, open-ended. NEW is not X's company of before. The night after shows it."""
    day = on("2026-12-28")
    before = index({"2026-11-03": "X A", "2026-12-21": "X A NEW"})
    changes = {"SPX": tuple(Change(day, *line.split()) for line in page)}
    review = rename("2026-12-28", "NEW", "X"), rename("2026-12-28", "X", "XOLD")
    for given in (review, review[:1]):
        nights = Nights()
        nights.daily("X other 2026-11-02", "A a 2026-11-02")
        nights.link({"SPX": before}, utc("2026-12-29T03:30"), given, changes)
        days = [on("2026-12-22"), day]
        assert nights.read_back(nights.held, days) == [
            (d, symbol, who)
            for d in days
            for symbol, who in (("A", "a"), ("NEW", None), ("X", "other"))
        ]

    nights.daily("X other 2026-11-02 2026-12-28", "X n 2026-12-28", at=utc("2026-12-30T02:00"))
    nights.daily("XOLD other 2026-12-28", at=utc("2026-12-30T02:00"), source="manual")
    shown = before | index({"2026-12-28": "XOLD A X"})
    links = nights.link({"SPX": shown}, utc("2026-12-30T03:30"), review, changes)
    assert not links.unresolved
    assert nights.read_back(nights.held, days) == [
        (days[0], "A", "a"),
        (days[0], "NEW", "n"),
        (days[0], "X", "other"),
        (day, "A", "a"),
        (day, "X", "n"),
        (day, "XOLD", "other"),
    ]


def test_a_class_change_reviewed_before_its_day():
    compositions = {"SPX": index({"2026-11-03": "UA UA.C"})}
    review = rename("2026-12-28", "UA", "UAA"), rename("2026-12-28", "UA.C", "UA")
    daily = "UA a 2026-11-02", "UA.C c 2026-11-02"
    assert linked(compositions, *daily, renames=review) == (
        {"UA a 2026-11-03", "UA.C c 2026-11-03"},
        [],
    )


def test_renames_in_a_row():
    review = rename("2024-03-25", "TWO", "THREE"), rename("2020-01-06", "ONE", "TWO")
    whole = {"ONE x 2016-01-04 2020-01-06", "TWO x 2020-01-06 2024-03-25", "THREE x 2024-03-25"}
    for daily in ("THREE x 2024-05-01", "TWO x 2023-01-03 2023-06-01", "ONE x 2018-01-02"):
        assert linked(CHAIN, daily, renames=review) == (whole, [])
    # the middle one is not reviewed: the chain stops there
    assert linked(CHAIN, "THREE x 2024-05-01", renames=review[:1]) == (
        {"TWO x 2020-01-06 2024-03-25", "THREE x 2024-03-25"},
        ["ONE 2016-01-04 2020-01-06"],
    )


def test_a_rename_that_nobody_reviewed():
    """One symbol out and one in on one day: a rename seen in the list looks like any
    replacement. Each has what the daily source says of its own ticker, and nothing more."""
    assert linked(RENAMED, "NEW x 2024-05-01", "A a 2024-01-02") == (
        {"NEW x 2024-03-25", "A a 2016-01-04"},
        ["OLD 2016-01-04 2024-03-25"],
    )
    daily = "OLD x 2024-01-02 2024-03-25", "NEW x 2024-03-25", "A a 2024-01-02"
    rows, unresolved = linked(RENAMED, *daily)
    assert {"OLD x 2016-01-04 2024-03-25", "NEW x 2024-03-25"} < rows and not unresolved


@pytest.mark.parametrize(
    "review",
    [
        rename("2023-01-03", "OLD", "NEW"),  # not the day the composition turns
        rename("2024-03-26", "OLD", "NEW"),
        rename("2024-03-25", "NEW", "OLD"),  # the other way
        rename("2024-03-25", "OLD", "ELSE"),  # a symbol the index does not hold
    ],
)
def test_a_rename_of_another_day_or_symbol_joins_nothing(review):
    rows, unresolved = linked(RENAMED, "NEW x 2024-05-01", renames=[review])
    assert not [row for row in rows if row.startswith("OLD")]
    assert any(part.startswith("OLD 2016-01-04") for part in unresolved)


def test_a_rename_seen_two_days_later_in_the_other_index():
    compositions = RENAMED | {"NDX": index({"2017-01-03": "OLD", "2024-03-27": "NEW"})}
    review = [rename("2024-03-25", "OLD", "NEW")]
    assert linked(compositions, "NEW x 2024-05-01", "A a 2024-01-02", renames=review) == (
        {"OLD x 2016-01-04 2024-03-25", "NEW x 2024-03-25", "A a 2016-01-04"},
        ["OLD 2024-03-25 2024-03-27"],
    )


# --- from one night to the next -------------------------------------------------------------------


def later(hours: int) -> datetime:
    return NIGHT + timedelta(hours=hours)


def test_a_daily_mapping_that_changes():
    nights, compositions = Nights(), {"SPX": index({"2016-01-04": "X"})}
    nights.daily("X one 2024-01-02 2026-12-19")
    assert said(nights.link(compositions).rows) == {"X one 2016-01-04"}
    # the window grows with the prices: the link does not move
    nights.daily("X one 2024-01-02 2026-12-22", at=later(1))
    assert nights.link(compositions, later(2)).rows.num_rows == 0
    # another instrument: the old row is emptied and the new one lands, in one batch
    nights.daily("X one 2024-01-02 2024-01-02", "X two 2024-01-02", at=later(3))
    links = nights.link(compositions, later(4))
    assert said(links.rows) == {"X one 2016-01-04 2016-01-04", "X two 2016-01-04"}
    assert set(links.rows["known_at"].to_pylist()) == {later(4)}
    # both at once: nobody; and back to the first
    nights.daily("X one 2024-01-02 2025-01-02", at=later(5))
    links = nights.link(compositions, later(6))
    assert (said(links.rows), missing(links)) == (
        {"X two 2016-01-04 2016-01-04"},
        ["X 2016-01-04"],
    )
    nights.daily("X two 2024-01-02 2024-01-02", at=later(7))
    assert said(nights.link(compositions, later(8)).rows) == {"X one 2016-01-04"}


def test_a_member_that_enters_today_waits_for_its_price():
    """The daily mapping ends with the last price: on Monday evening, before the night's map, it
    ends on Friday. Another call after the map links the new member."""
    nights = Nights()
    nights.daily("NEW n 2024-01-02 2026-12-19", "A a 2024-01-02")
    compositions = {"SPX": index({"2016-01-04": "A", "2026-12-21": "A NEW"})}
    links = nights.link(compositions, utc("2026-12-21T22:00"))
    assert missing(links) == ["NEW 2026-12-21"]
    nights.daily("NEW n 2024-01-02 2026-12-22", at=later(1))
    links = nights.link(compositions, later(2))
    assert (said(links.rows), missing(links)) == ({"NEW n 2026-12-21"}, [])


def test_a_membership_that_ends():
    nights = Nights()
    nights.daily("X x 2024-01-02 2026-12-22", "A a 2024-01-02")
    before = index({"2016-01-04": "X A"})
    nights.link({"SPX": before})
    links = nights.link({"SPX": before | index({"2026-12-21": "A"})}, later(24))
    assert said(links.rows) == {"X x 2016-01-04 2026-12-21"}
    # the ticker's next owner enters: a second row, and the first stays
    after = before | index({"2026-12-21": "A", "2027-06-21": "A X"})
    nights.daily("X other 2027-02-01", at=utc("2027-02-02T06:00"))
    links = nights.link({"SPX": after}, utc("2027-06-22T03:30"))
    assert said(links.rows) == {"X other 2027-06-21"}
    assert [who for *_, who in nights.read_back({"SPX": after})] == ["a", "x", "a", "a", "other"]


def test_a_restatement_that_moves_the_start():
    """Later, then earlier, with another instrument at the same time."""
    nights = Nights()
    nights.daily("X x 2024-01-02", "A a 2024-01-02")
    nights.link({"SPX": index({"2016-01-04": "A", "2017-03-20": "A X"})})
    moved = {"SPX": index({"2016-01-04": "A", "2017-03-20": "A", "2017-06-19": "A X"})}
    links = nights.link(moved, later(24))
    assert said(links.rows) == {"X x 2017-03-20 2017-03-20", "X x 2017-06-19"}
    nights.daily("X x 2024-01-02 2024-01-02", "X y 2024-01-02", at=later(30))
    moved = {"SPX": index({"2016-01-04": "A X"})}
    links = nights.link(moved, later(48))
    assert said(links.rows) == {"X x 2017-06-19 2017-06-19", "X y 2016-01-04"}
    # taken back altogether
    links = nights.link({"SPX": index({"2016-01-04": "A"})}, later(72))
    assert (said(links.rows), missing(links)) == ({"X y 2016-01-04 2016-01-04"}, [])


def test_a_rename_reviewed_afterwards():
    """Seen in the list on 03-27, dated 03-25 by the review: both rows move in one batch."""
    nights = Nights()
    nights.daily("NEW x 2024-05-01")
    seen = {"SPX": index({"2016-01-04": "OLD", "2024-03-27": "NEW"})}
    assert missing(nights.link(seen)) == ["OLD 2016-01-04 2024-03-27"]
    true = {"SPX": index({"2016-01-04": "OLD", "2024-03-25": "NEW", "2024-03-27": "NEW"})}
    links = nights.link(true, later(24), renames=[rename("2024-03-25", "OLD", "NEW")])
    assert said(links.rows) == {
        "NEW x 2024-03-27 2024-03-27",
        "NEW x 2024-03-25",
        "OLD x 2016-01-04 2024-03-25",
    }


def test_a_reviewed_row_for_the_index_symbol_wins():
    """``wikipedia:<symbol>`` in the operator's mapping file: the rule steps aside for that
    symbol, as the mapper does for a series; two rows would make every reader raise."""
    nights = Nights()
    compositions = {"SPX": index({"2016-01-04": "X A", "2019-06-03": "A", "2025-03-24": "A X"})}
    nights.daily("X new 2024-01-02", "A a 2024-01-02")
    nights.link(compositions)
    whole = "wikipedia:X old 2015-01-02 2019-06-03", "wikipedia:X new 2025-01-02"
    # the mapper closes the rows of a series that the review names, in the same batch
    manual = [
        dict(
            zip(MANUAL_SCHEMA.names, ("wikipedia", "X", None, figi, start, end, None), strict=True)
        )
        for figi, start, end in (
            ("BBG000000001", on("2015-01-02"), on("2019-06-03")),
            ("BBG000000002", on("2025-01-02"), None),
        )
    ]
    got = build_mapping(
        None,
        existing=nights.store.read(INSTRUMENT_IDENTIFIERS),
        load_time=later(1),
        spans=SPAN_SCHEMA.empty_table(),
        manual=pa.Table.from_pylist(manual, schema=MANUAL_SCHEMA),
        sources=discover_sources(),
    ).identifiers
    rows = got.filter(pc.equal(got["source_code"], "wikipedia"))
    assert said(rows) == {"X new 2025-03-24 2025-03-24"}
    nights.store.land(INSTRUMENT_IDENTIFIERS, rows, later(1))
    nights.daily(*whole, at=later(1), source="manual")
    links = nights.link(compositions, later(2))
    assert (links.rows.num_rows, links.unresolved) == (0, ())
    # had it not closed them, this run would; a review of one membership says nothing of the other
    nights = Nights()
    nights.daily("X new 2024-01-02", "A a 2024-01-02")
    nights.link(compositions)
    nights.daily(whole[0], at=later(1), source="manual")
    links = nights.link(compositions, later(2))
    assert (said(links.rows), missing(links)) == (
        {"X new 2025-03-24 2025-03-24"},
        ["X 2025-03-24"],
    )
    # one that covers a part of a membership leaves the rest, but for what is still to come
    weekly = compositions["SPX"] | index({"2025-06-02": "A X", "2026-01-02": "A X"})
    nights.daily("wikipedia:X new 2025-06-02 2026-01-02", at=later(3), source="manual")
    assert missing(nights.link({"SPX": weekly}, later(4))) == [
        "X 2025-03-24 2025-06-02",
        "X 2026-01-02",
    ]
    nights.daily("wikipedia:X new 2025-06-02 2027-01-04", at=later(5), source="manual")
    assert missing(nights.link({"SPX": weekly}, later(6))) == ["X 2025-03-24 2025-06-02"]
    nights.daily("wikipedia:X new 2025-06-02 2025-06-02", at=later(7), source="manual")
    # the review goes: the rule is back
    nights.daily("wikipedia:X old 2015-01-02 2015-01-02", at=later(8), source="manual")
    assert said(nights.link(compositions, later(9)).rows) == {"X new 2025-03-24"}


def test_the_date_of_knowledge():
    compositions, have = {"SPX": index({"2016-01-04": "X"})}, mapped("X x 2024-01-02")
    links = link(alone(compositions), have)
    assert links.rows.to_pylist() == [
        {
            "instrument_id": "x",
            "id_scheme": "source_symbol",
            "id_value": "wikipedia:X",
            "valid_to": None,
            "link_reason": None,
            "known_at_basis": "load_time",
            "valid_date": on("2016-01-04"),
            "known_at": NIGHT,
            "known_at_kind": "collected",
            "source_code": "wikipedia",
            "source_doc_id": None,
        }
    ]
    have = pa.concat_tables([have, links.rows])
    ended = alone({"SPX": index({"2016-01-04": "X", "2026-12-21": "A"})})
    for at in (NIGHT, NIGHT - timedelta(days=1)):
        # the publisher would refuse the row, or the readers keep the old one
        with pytest.raises(ValueError, match="known_at"):
            link(ended, have, at=at)
        assert link(alone(compositions), have, at=at).rows.num_rows == 0
    with pytest.raises(ValueError, match="timezone"):
        link(ended, have, at=datetime(2026, 12, 22, 3, 30))


# --- a real store ---------------------------------------------------------------------------------


@pytest.fixture
def lake(tmp_path) -> Lake:
    lake = Lake(tmp_path)
    approve_contract(lake.cfg, INSTRUMENT_IDENTIFIERS, "test")
    start, known = utc("2026-01-01T00:00"), discover_sources()
    declared = [known[code] for code in ("manual", "massive")]
    lake.land(SOURCES, sources_table(declared, known_at=start), start)
    return lake


def test_nights_in_a_real_store(lake):
    """An S&P 500 of six and a Nasdaq-100 of two, prices since 2024: what the readers of
    open-data-store say of 2016 and of today, on the first night and after a new mapping."""
    spx = index(
        {
            "2016-01-04": "STAYS HAND GONE OLD UA",
            "2016-02-01": "STAYS HAND GONE OLD UA UA.C",
            "2016-02-22": "STAYS HAND GONE OLD UA UAA",
            "2016-03-21": "STAYS HAND OLD UA UAA",
            "2026-11-16": "STAYS HAND NEW UA UAA",
            "2026-12-21": "STAYS HAND NEW UA UAA COMES",
        }
    )
    ndx = index({"2016-01-04": "STAYS COMES", "2026-12-21": "STAYS COMES"})
    compositions = {"SPX": spx, "NDX": ndx}
    renames = (
        rename("2016-02-22", "UA", "UAA"),
        rename("2016-02-22", "UA.C", "UA"),
        rename("2026-11-16", "OLD", "NEW"),
    )
    for code, held in compositions.items():

        def known(day):
            return known_for(day, first_fetch=NIGHT, first_seen=NIGHT, now=NIGHT)

        args = {"known": known, "fetched_at": NIGHT}
        for contract, table in (
            (INDEX_SNAPSHOTS, snapshot_rows(code, held, None, **args)),
            (INDEX_CHANGES, change_rows(code, held, None, None, **args)),
        ):
            if table.num_rows:
                lake.land(contract, table, NIGHT)

    nights = Nights(lake)
    prices = [f"{s} {s.lower()} 2024-01-02 2026-12-22" for s in ("STAYS", "UA", "UAA", "COMES")]
    nights.daily(*prices, "OLD new 2024-01-02 2026-11-16", "GONE other 2024-01-02 2026-12-22")
    nights.daily("HAND hand 2026-11-27", source="manual")

    first = nights.link(compositions, NIGHT, renames)
    assert said(first.rows) == {
        "STAYS stays 2016-01-04",
        "HAND hand 2016-01-04",
        "OLD new 2016-01-04 2026-11-16",
        "NEW new 2026-11-16",
        "UA uaa 2016-01-04 2016-02-22",
        "UA.C ua 2016-02-01 2016-02-22",
        "UA ua 2016-02-22",
        "UAA uaa 2016-02-22",
        "COMES comes 2016-01-04",
    }
    assert missing(first) == ["GONE 2016-01-04 2016-03-21"]

    def members(code: str, at: datetime) -> tuple[set[str], set[str]]:
        """The instruments in the index that day, and the symbols counted as unresolved."""
        args = (lake.read(INDEX_SNAPSHOTS), lake.read(INSTRUMENT_IDENTIFIERS))
        options = {"index_code": code, "as_of": at, "changes": lake.read(INDEX_CHANGES)}
        inside, unknown = (
            {
                row[name]
                for row in reader(*args, **options).to_pylist()
                if row[start] <= at.date()
                and (row["valid_to"] is None or at.date() < row["valid_to"])
            }
            for reader, name, start in (
                (membership_intervals, "instrument_id", "valid_from"),
                (unresolved_members, "source_symbol", "first_seen"),
            )
        )
        return inside, unknown

    then = {"stays", "hand", "new"}
    assert members("SPX", utc("2016-01-15T22:00")) == (then | {"uaa"}, {"GONE"})
    assert members("SPX", utc("2016-02-15T22:00")) == (then | {"uaa", "ua"}, {"GONE"})
    assert members("SPX", utc("2016-03-01T22:00")) == (then | {"uaa", "ua"}, {"GONE"})
    assert members("SPX", utc("2016-04-15T22:00")) == (then | {"uaa", "ua"}, set())
    assert members("SPX", NIGHT) == (then | {"uaa", "ua", "comes"}, set())
    assert members("NDX", utc("2016-01-15T22:00")) == ({"stays", "comes"}, set())
    assert members("NDX", NIGHT) == ({"stays", "comes"}, set())

    # the mapper moves one ticker and loses another; both dates follow, and nothing else moves
    nights.daily(
        "STAYS stays 2024-01-02 2024-01-02",
        "STAYS moved 2024-01-02 2026-12-22",
        "COMES comes 2024-01-02 2024-01-02",
        at=later(1),
    )
    second = nights.link(compositions, later(2), renames)
    assert said(second.rows) == {
        "STAYS stays 2016-01-04 2016-01-04",
        "STAYS moved 2016-01-04",
        "COMES comes 2016-01-04 2016-01-04",
    }
    then = {"moved", "hand", "new"}
    assert members("SPX", utc("2016-01-15T22:00")) == (then | {"uaa"}, {"GONE"})
    assert members("SPX", later(2)) == (then | {"uaa", "ua"}, {"COMES"})
    assert members("NDX", utc("2016-01-15T22:00")) == ({"moved"}, {"COMES"})
    assert members("NDX", later(2)) == ({"moved"}, {"COMES"})


def test_the_real_pages_on_a_store_that_starts_in_2024():
    """The S&P 500 since 2015, a daily source with today's tickers only. The tickers of members
    long gone that another company has now are there too: none is linked."""
    listed = real(SPX, "members", SPX.members_title)
    page = real(SPX, "changes", SPX.changes_title)
    since, last = date(2015, 1, 2), date(2026, 12, 21)
    built = first_build(
        SPX, listed, page, load_corrections(), since=since, opened=last, lag_sessions=5
    ).compositions
    ever = set().union(*built.values()) - {"SATS"}  # ECHO since June 2026
    nights = Nights()
    nights.daily(*(f"{symbol} now-{symbol} 2024-01-02 2026-12-22" for symbol in sorted(ever)))
    links = nights.link({"SPX": built}, renames=load_corrections(), changes={"SPX": page})

    prices = date(2024, 1, 2)
    gone = {s for s, _, end in links.unresolved}
    assert all(end is not None and end <= prices for _, _, end in links.unresolved)
    read = nights.read_back({"SPX": built})
    assert {s for day, s, who in read if who is None} == gone
    assert not [s for day, s, who in read if who is None and day >= prices]
    then = max(day for day in built if day <= date(2016, 6, 30))
    counts = [
        sum(1 for day, _, who in read if day == when and (who is None) == unknown)
        for when in (then, last)
        for unknown in (False, True)
    ]
    assert counts[0] + counts[1] == len(built[then]) and counts[1] > 100
    assert counts[2:] == [503, 0]


# --- size -----------------------------------------------------------------------------------------


def test_a_store_of_57_000_rows():
    """The NAS: 11,400 tickers with five rows each. The table stays in Arrow: only the rows of the
    index symbols become Python objects."""
    tickers = [f"T{n}" for n in range(11_400)]
    count = len(tickers) * 5
    schemes = ["source_symbol", "ticker", "composite_figi", "share_class_figi", "cik"]
    schema = INSTRUMENT_IDENTIFIERS.schema
    columns = {
        "instrument_id": [f"mof:{t}" for t in tickers for _ in schemes],
        "id_scheme": schemes * len(tickers),
        "id_value": [f"massive:{t}" if s == schemes[0] else t for t in tickers for s in schemes],
        "valid_to": [None] * count,
        "link_reason": [None] * count,
        "known_at_basis": ["load_time"] * count,
        "valid_date": [date(2024, 1, 2)] * count,
        "known_at": [LOADED] * count,
        "known_at_kind": ["collected"] * count,
        "source_code": ["massive"] * count,
        "source_doc_id": [None] * count,
    }
    have = pa.table({f.name: pa.array(columns[f.name], f.type) for f in schema}, schema=schema)
    assert have.num_rows == 57_000
    found = alone({"SPX": index({"2016-01-04": " ".join(tickers[:600])})})
    tracemalloc.start()
    try:
        links = link(found, have)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert (links.rows.num_rows, links.unresolved) == (600, ())
    assert peak < 5_000_000  # the whole table as Python rows: some 60 MB


# --- invented histories ---------------------------------------------------------------------------


STEPS = [date(2016, 1, 4) + timedelta(days=28 * n) for n in range(60)]


class World:
    """Companies that take, change, exchange and leave tickers, in and out of two indices. The
    page has most entries and exits; one rename in two is reviewed. When a ticker changes hands
    inside an index on one day, the review or at least one row of the page says so."""

    def __init__(self, dice: random.Random) -> None:
        self.dice, self.renames, self.changes = dice, [], {"SPX": [], "NDX": []}
        self.holder: list[dict[str, int]] = []  # by step: ticker -> company
        self.inside: list[dict[str, set[int]]] = []  # by step: index -> companies
        holder = dict(zip("ABCDEFGH", range(8), strict=True))
        inside = {"SPX": {0, 1, 2, 3}, "NDX": {2, 3, 4}}
        self.count = 8
        for n in range(len(STEPS)):
            if n:
                holder, inside = self.move(STEPS[n], holder, inside)
            self.holder.append(holder)
            self.inside.append(inside)

    def move(self, day: date, holder, inside):
        dice, now = self.dice, dict(holder)
        into = {code: set(companies) for code, companies in inside.items()}
        events = ("rename", "swap", "take over", "leave", "new", "join", "join", "out")
        event = "new" if len(now) < 5 else dice.choice(events) if len(now) < 12 else "leave"
        ticker, other = dice.sample(sorted(now), 2)
        company, free = now[ticker], [t for t in "ABCDEFGHIJKL" if t not in now]
        renamed = []
        if event in ("rename", "swap"):
            now[free[0]] = now.pop(ticker)
            renamed.append((ticker, free[0]))
        if event == "swap":  # another company takes the ticker left that very day
            now[ticker] = now.pop(other)
            renamed.append((other, ticker))
        if event in ("take over", "leave"):
            del now[ticker]
            where = [code for code in into if company in into[code]]
            for companies in into.values():
                companies.discard(company)
            if event == "take over":
                now[ticker], self.count = self.count, self.count + 1
                if where:
                    into[dice.choice(where)].add(now[ticker])
        if event == "new":
            now[free[-1]], self.count = self.count, self.count + 1
        if event == "join":
            into[dice.choice(("SPX", "NDX"))].add(company)
        if event == "out":
            into[dice.choice(("SPX", "NDX"))].discard(company)

        reviewed = [pair for pair in renamed if dice.random() < 0.5]
        self.renames += [Correction("SPX", day, "rename", *pair, "notice") for pair in reviewed]
        told = {symbol for pair in reviewed for symbol in pair}
        for code, rows in self.changes.items():
            before = {(t, c) for t, c in holder.items() if c in inside[code]}
            after = {(t, c) for t, c in now.items() if c in into[code]}
            page = [Change(day, "remove", t) for t, _ in before - after]
            page += [Change(day, "add", t) for t, _ in after - before]
            passed = {t for t, _ in before - after} & {t for t, _ in after - before} - told
            kept = {t: dice.choice(("add", "remove")) for t in sorted(passed)}
            rows += [c for c in sorted(page) if dice.random() < 0.7 or kept.get(c.symbol) == c.kind]
        return now, into

    def composition(self, code: str, step: int) -> frozenset[str]:
        inside = self.inside[step][code]
        return frozenset(t for t, company in self.holder[step].items() if company in inside)

    def runs(self, code: str, ticker: str, now: int) -> list[list[date]]:
        """The dates of each stay of one company in the index under that ticker."""
        out, last = [], None
        for day, holder, inside in zip(STEPS[: now + 1], self.holder, self.inside, strict=False):
            company = holder.get(ticker)
            company = company if company in inside[code] else None
            if company is not None:
                if company != last:
                    out.append([])
                out[-1].append(day)
            last = company
        return out


class Source:
    """A truthful daily source with prices since step ``first``: each ticker is its company over
    the dates priced so far, for the tickers it has mapped yet. ``name``: the instruments."""

    def __init__(self, world: World, first: int) -> None:
        self.world, self.first, dice = world, first, world.dice
        pairs = sorted({pair for held in world.holder for pair in held.items()})
        self.unmapped = [pair for pair in pairs if dice.random() < 0.3]
        self.name = {company: f"c{company}" for _, company in pairs}
        self.published: set[tuple[str, str, date, date | None]] = set()

    def night(self, now: int) -> list[str]:
        """The rows that the mapper lands: windows that grow or stay open, a ticker mapped, an
        instrument that becomes another one."""
        dice, holder, wanted = self.world.dice, self.world.holder, set()
        self.unmapped = [pair for pair in self.unmapped if dice.random() > 0.05]
        if dice.random() < 0.2:
            company = dice.choice(sorted(self.name))
            self.name[company] += "'"
        for ticker in {t for held in holder[self.first : now + 1] for t in held}:
            start = self.first
            while start <= now:
                company, end = holder[start].get(ticker), start
                while end <= now and holder[end].get(ticker) == company:
                    end += 1
                if company is not None and (ticker, company) not in self.unmapped:
                    grows = None if company % 2 else STEPS[now] + timedelta(days=1)
                    stop = STEPS[end] if end <= now else grows
                    wanted.add((ticker, self.name[company], STEPS[start], stop))
                start = end
        rows = wanted - self.published
        rows |= {(*key, key[2]) for *key, _ in self.published} - {(*k, k[2]) for *k, _ in wanted}
        self.published = wanted
        return sorted(f"{ticker} {name} {text(*window)}" for ticker, name, *window in rows)


@pytest.mark.parametrize("seed", range(40))
def test_no_link_names_another_company(seed):
    """Every night, over the whole history: a member resolves to its own company or to nobody, and
    to its company when the daily source has its ticker on one day of that membership. Some
    compositions are late and restated afterwards: on those nights the readers must still answer
    (``Nights.link``), what they say of a false composition is not judged."""
    dice = random.Random(seed)
    world, nights = World(dice), Nights()
    source = Source(world, dice.randint(10, 40))
    late = {(n, code) for n in range(1, 50) for code in world.changes if dice.random() < 0.05}
    held = {
        code: [
            n
            for n in range(len(STEPS))
            if not n
            or world.composition(code, n) != world.composition(code, n - 1)
            or dice.random() < 0.1
        ]
        for code in world.changes
    }
    resolved = 0
    page = world.changes
    for now in range(source.first, len(STEPS)):
        coming = STEPS[now] + timedelta(days=28)
        at = datetime(*STEPS[now].timetuple()[:3], 3, 30, tzinfo=UTC) + timedelta(days=1)
        if lines := source.night(now):
            nights.daily(*lines, at=at)
        late = {key for key in sorted(late) if now < 50 and dice.random() > 0.2}
        compositions = {
            code: {
                STEPS[n]: world.composition(code, n - 1 if (n, code) in late else n)
                for n in dates
                if n <= now
            }
            for code, dates in held.items()
        }
        read = {code: [c for c in rows if c.effective <= coming] for code, rows in page.items()}
        nights.link(compositions, at + timedelta(hours=1), world.renames, read)
        if any(n <= now for n, _ in late):
            continue
        days = STEPS[: now + 1]
        who = {(day, symbol): who for day, symbol, who in nights.read_back(nights.held, days)}
        for (day, symbol), instrument in who.items():
            owner = source.name[world.holder[STEPS.index(day)][symbol]]
            assert instrument in (None, owner), (STEPS[now], day, symbol)
            resolved += instrument is not None
        for symbol, instrument, start, end in source.published:
            for code in compositions:
                for run in world.runs(code, symbol, now):
                    if any(start <= day and (end is None or day < end) for day in run):
                        assert {who[day, symbol] for day in run} == {instrument}, (code, run)
    assert resolved
