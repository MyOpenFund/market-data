"""The composition of an index from its two pages (chantier 7, task 3).

The replays use the real tables of ``tests/fixtures/wikipedia``. The other tests use an invented
index in August 2026, whose sessions are every weekday (3-7, 10-14, 17-21, 24-28, 31)."""

import random
from collections.abc import Iterable, Mapping
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from market_data.compositions.pages import (
    INDEX_PAGES,
    Change,
    Listed,
    Page,
    parse_changes,
    parse_members,
)
from market_data.compositions.timeline import (
    Correction,
    Outcome,
    advance,
    first_build,
    load_corrections,
)

FIXTURES = Path(__file__).parent / "fixtures" / "wikipedia"
SPX, NDX = INDEX_PAGES["SPX"], INDEX_PAGES["NDX"]


# --- the real tables ------------------------------------------------------------------------------


def real(rule, name: str, title: str):
    path = FIXTURES / f"{rule.index_code.lower()}_{name}.html"
    now = datetime(2026, 12, 21, 21, 16, tzinfo=UTC)
    page = Page(title=title, revision=7, fetched_at=now, html=path.read_text(encoding="utf-8"))
    return (parse_members if name == "members" else parse_changes)(page, rule)


@pytest.fixture(scope="module")
def spx():
    return real(SPX, "members", SPX.members_title), real(SPX, "changes", SPX.changes_title)


REPLAY = {"since": date(2026, 11, 2), "opened": date(2026, 12, 21), "lag_sessions": 5}


def test_replay_2026_12_21(spx):
    """The list still had ARE and MOS on the evening they left."""
    outcome = first_build(SPX, *spx, (), **REPLAY)
    assert outcome.status == "list_late"
    held = outcome.compositions
    assert list(held) == [date(2026, 11, 2), date(2026, 12, 2), date(2026, 12, 4), REPLAY["opened"]]
    last, before, first = held[REPLAY["opened"]], held[date(2026, 12, 4)], held[date(2026, 11, 2)]
    assert len(last) == 503
    assert {"LNG", "ROIV"} <= last and not {"ARE", "MOS"} & last
    assert {"ARE", "MOS", "RKT"} <= before and not {"TECH", "LNG", "ROIV"} & before
    assert {"AES", "OKTA"} <= first and not {"KVUE", "SN"} & first
    assert outcome.differences == ("+LNG", "+ROIV", "-ARE", "-MOS")
    assert outcome.contradictions == {}
    assert [f"{c.effective:%m-%d} {c.kind} {c.symbol}" for c in outcome.applied] == [
        "12-02 add SN",
        "12-02 remove AES",
        "12-04 add RKT",
        "12-04 remove TECH",
        "12-21 add LNG",
        "12-21 add ROIV",
        "12-21 remove ARE",
        "12-21 remove MOS",
    ]
    assert outcome.applied[4].name == "Cheniere Energy"


def test_replay_goes_on_the_next_nights(spx):
    """The same two pages again: nothing to land, and the late list is a conflict on 12-29, the
    sixth session (Christmas is not one)."""
    published = first_build(SPX, *spx, (), **REPLAY).compositions
    for day in (21, 22, 23, 24, 28):
        outcome = night(SPX, published, spx[1], spx[0], date(2026, 12, day))
        assert (outcome.status, outcome.compositions) == ("list_late", {}), day
    outcome = night(SPX, published, spx[1], spx[0], date(2026, 12, 29))
    assert (outcome.status, outcome.compositions) == ("refused", {})  # four symbols
    assert outcome.differences == ("+LNG", "+ROIV", "-ARE", "-MOS")


def test_backward_contradictions(spx):
    since = date(2015, 1, 2)
    outcome = first_build(SPX, *spx, (), since=since, opened=date(2026, 12, 21), lag_sessions=5)
    assert outcome.status == "list_late"
    assert outcome.contradictions == {2026: 1, 2021: 1, 2018: 1, 2017: 1, 2016: 1, 2015: 2}
    assert [f"{c.effective} {c.kind} {c.symbol}" for c in outcome.set_aside] == [
        "2015-03-23 remove AGN",
        "2015-09-18 add FOX",
        "2016-04-08 add UA.C",
        "2017-06-19 add RE",
        "2018-06-20 add FLT",
        "2021-09-20 add CDAY",
        "2026-03-23 add SATS",
    ]
    assert min(outcome.compositions) == since
    assert {len(c) for c in outcome.compositions.values()} <= set(range(500, 512))
    # in from the start here, later according to the list, and no such entry in the page
    late = ["CPAY", "D", "ECHO", "EG", "SRE", "SW", "TROW"]
    assert [m.symbol for m in outcome.undated] == late
    # none of the seven comes back as a late row the next night
    again = night(SPX, outcome.compositions, spx[1], spx[0], date(2026, 12, 22))
    assert (again.status, again.compositions) == ("list_late", {})
    assert again.contradictions == outcome.contradictions


SINCE_2015 = {"since": date(2015, 1, 2), "opened": date(2026, 12, 21), "lag_sessions": 5}


@pytest.mark.parametrize("corrections", [(), load_corrections()], ids=["as is", "corrected"])
def test_a_first_build_from_a_page_cut_short_is_refused(spx, corrections):
    """The contradictions do not show it: fewer rows, fewer of them. The entries that the list
    dates do: 7 or 3 of 190 are not in the whole page, 12 at least without one year."""
    listing, changes = spx
    outcome = first_build(SPX, listing, changes, corrections, **SINCE_2015)
    assert (outcome.status, len(outcome.undated)) == ("list_late", 3 if corrections else 7)
    cut = {year: [c for c in changes if c.effective.year != year] for year in range(2015, 2027)}
    cut["before 2020"] = [c for c in changes if c.effective.year >= 2020]
    cut["one in two"] = changes[::2]
    for name, left in cut.items():
        limits = {"max_contradictions": 1}  # not the reason here
        outcome = first_build(SPX, listing, left, corrections, **SINCE_2015, **limits)
        assert (outcome.status, outcome.compositions) == ("refused", {}), name
        assert len(outcome.undated) >= 12, name


def test_a_first_build_from_a_list_without_dates(spx):
    """The same pages read as the Nasdaq-100 ones: what is left to see that rows are missing."""
    rule = replace(NDX, low=495, high=520)
    listing = tuple(replace(m, cik=None, added=None) for m in spx[0])
    changes = spx[1]

    def status(left, **options) -> str:
        limit = {"max_contradictions": 0.03}  # that of the S&P 500, whose pages these are
        return first_build(rule, listing, left, (), **SINCE_2015 | limit | options).status

    assert status(changes) == "list_late"
    since_2015 = [c for c in changes if c.effective.year >= 2015]
    assert since_2015[0].effective > date(2015, 1, 2)
    assert status(since_2015) == "refused"  # nothing says what came before its oldest row
    assert status(since_2015, since=since_2015[0].effective) == "list_late"
    assert status([c for c in changes if c.effective.year >= 2020]) == "refused"
    assert status(()) == "refused"
    # one in two: 43 contradictions for some 260 changes; 7 for 521 in the whole page
    assert status(changes[::2]) == "refused"
    assert status(changes[::2], max_contradictions=0.5) == "list_late"
    assert status(changes, max_contradictions=0.01) == "refused"


def test_a_first_build_from_the_real_nasdaq_page_without_one_year_is_refused():
    """No contradiction in the whole page; two at least once the rows of a year are missing. The
    first year is the exception: nothing older contradicts its absence."""
    listing = real(NDX, "members", NDX.members_title)
    changes = real(NDX, "changes", NDX.changes_title)
    whole = first_build(NDX, listing, changes, (), **SINCE_2015)
    assert (whole.status, whole.contradictions) == ("good", {})
    assert {len(c) for c in whole.compositions.values()} <= set(range(100, 108))
    for year in range(2016, 2027):
        left = [c for c in changes if c.effective.year != year]
        outcome = first_build(NDX, listing, left, (), **SINCE_2015)
        assert (outcome.status, outcome.compositions) == ("refused", {}), year


def test_the_shipped_correction_settles_2026(spx):
    corrections = load_corrections()
    since, opened = date(2026, 1, 2), date(2026, 12, 21)
    outcome = first_build(SPX, *spx, corrections, since=since, opened=opened, lag_sessions=5)
    assert (outcome.contradictions, outcome.undated) == ({}, ())
    held = outcome.compositions
    assert not {"SATS", "ECHO"} & held[since]
    assert "SATS" in held[date(2026, 3, 23)] and "ECHO" not in held[date(2026, 6, 22)]
    assert "ECHO" in held[date(2026, 6, 24)] and "SATS" not in held[date(2026, 6, 24)]
    again = night(SPX, held, spx[1], spx[0], opened, corrections)
    assert (again.status, again.compositions, again.set_aside) == ("list_late", {}, ())


def test_ndx_backward():
    members = real(NDX, "members", NDX.members_title)
    changes = real(NDX, "changes", NDX.changes_title)
    since, opened = date(2015, 1, 2), date(2026, 12, 21)
    outcome = first_build(NDX, members, changes, (), since=since, opened=opened, lag_sessions=5)
    assert (outcome.status, outcome.contradictions) == ("good", {})
    again = night(NDX, outcome.compositions, changes, members, date(2026, 12, 22))
    assert (again.status, again.compositions) == ("good", {})


@pytest.mark.parametrize("damage", ["row deleted", "tickers swapped", "wrong year"])
def test_a_damaged_row_of_the_day_is_never_a_silent_composition(spx, damage):
    """The rows of 12-21 damaged, before the list shows them (the evening of the 21st) and once
    it does: at the latest when the list moves, a conflict; never LNG missing with "good"."""
    listing, changes = spx
    published = first_build(SPX, *spx, (), **REPLAY | {"opened": date(2026, 12, 18)}).compositions
    today = [c for c in changes if c.effective == date(2026, 12, 21)]
    rows = {
        "row deleted": [],
        "tickers swapped": [replace(c, kind="remove" if c.kind == "add" else "add") for c in today],
        "wrong year": [replace(c, effective=date(2027, 12, 21)) for c in today],
    }[damage]
    damaged = tuple(sorted({*changes} - {*today} | {*rows}))
    moved = [m for m in listing if m.symbol not in ("ARE", "MOS")]
    moved += [Listed("LNG", "Cheniere Energy", "0003570000", None), Listed("ROIV", "R", None, None)]
    outcome = night(SPX, published, damaged, moved, date(2026, 12, 21), previous=listing)
    assert outcome.status in ("conflict", "refused") and outcome.compositions == {}
    if damage == "tickers swapped":  # seen before the list moves
        outcome = night(SPX, published, damaged, listing, date(2026, 12, 21))
        assert outcome.status == "conflict" and outcome.compositions == {}


# --- a small index --------------------------------------------------------------------------------

SMALL = replace(SPX, low=1, high=20)
SMALL_NDX = replace(NDX, low=1, high=20)


def aug(day: int) -> date:
    return date(2026, 8, day)


def rows(*lines: str) -> tuple[Change, ...]:
    """ "12 +X -Y" is the page's rows of 12 August."""
    out = []
    for line in lines:
        day, *symbols = line.split()
        for text in symbols:
            kind = "add" if text[0] == "+" else "remove"
            out.append(Change(aug(int(day)), kind, text[1:], f"{text[1:]} Inc."))
    return tuple(sorted(out))


def members(symbols: str, same: Mapping[str, str] | None = None, cik: bool = True):
    """The list; ``same`` gives a symbol the CIK of another."""

    def number(symbol: str) -> str:
        return str(int.from_bytes((same or {}).get(symbol, symbol).encode())).zfill(10)

    return tuple(Listed(s, f"{s} Inc.", number(s) if cik else None, None) for s in symbols.split())


def held(text: Mapping[int, str]) -> dict[date, frozenset[str]]:
    return {aug(day): frozenset(symbols.split()) for day, symbols in text.items()}


def fix(day: int, action: str, symbol: str, new: str | None = None) -> Correction:
    return Correction("SPX", aug(day), action, symbol, new, "https://example.com/notice")


def night(rule, published, changes, listing, opened, corrections=(), **options) -> Outcome:
    if isinstance(opened, int):
        opened = aug(opened)
    options = {"lag_sessions": 5} | options
    return advance(
        rule, listing, changes, corrections, published=published, opened=opened, **options
    )


def small(published, changes, listing, opened, corrections=(), **options) -> Outcome:
    if isinstance(listing, str):
        listing = members(listing)
    return night(SMALL, held(published), changes, listing, opened, corrections, **options)


# the real pages begin long before any first date
OLDEST = Change(date(2007, 1, 3), "remove", "GONE", "Gone Inc.")


def build(changes, listing, corrections=(), since=3, opened=31, rule=SMALL, **options) -> Outcome:
    """A first build; the limit on the contradictions is for pages of hundreds of rows."""
    if isinstance(listing, str):
        listing = members(listing)
    since, opened = (aug(d) if isinstance(d, int) else d for d in (since, opened))
    options = {
        "since": since,
        "opened": opened,
        "lag_sessions": 5,
        "max_contradictions": 1,
    } | options
    return first_build(rule, listing, (OLDEST, *changes), corrections, **options)


def applied(outcome: Outcome, changes: str = "applied") -> list[str]:
    sign = {"add": "+", "remove": "-"}
    return [f"{c.effective.day} {sign[c.kind]}{c.symbol}" for c in getattr(outcome, changes)]


def withdrawn(outcome: Outcome) -> list[str]:
    return applied(outcome, "withdrawn")


def nights(published: Mapping[int, str], *steps, **options) -> list[Outcome]:
    """Several nights in a row, each (day, page rows, list), landing what each one gives."""
    outcomes = []
    for day, changes, listing in steps:
        outcomes.append(small(published, rows(*changes), listing, day, **options))
        new = outcomes[-1].compositions.items()
        published = published | {d.day: " ".join(sorted(c)) for d, c in new}
    return outcomes


def settled(outcome: Outcome, expected: Mapping, status: str = "good") -> None:
    if not all(isinstance(day, date) for day in expected):
        expected = held(expected)
    assert (outcome.status, outcome.compositions) == (status, expected)


def blocked(outcome: Outcome, status: str = "conflict") -> None:
    assert (outcome.status, outcome.compositions, outcome.applied) == (status, {}, ())


def test_nothing_new_gives_no_date():
    outcome = small({10: "A B"}, rows("10 +B"), "A B", 14)
    assert outcome == Outcome("good", {}, (), (), {}, ())


def test_an_announced_change_waits_then_applies_on_its_day():
    changes = rows("14 +X -B")
    settled(small({10: "A B"}, changes, "A B", 13), {})
    outcome = small({10: "A B"}, changes, "A X", 14)
    settled(outcome, {14: "A X"})
    assert outcome.applied == rows("14 +X -B") and outcome.differences == ()


def test_a_late_list_is_tolerated_five_sessions():
    changes = rows("12 +X -B")
    published = {10: "A B"}
    outcome = small(published, changes, "A B", 12)
    settled(outcome, {12: "A X"}, "list_late")
    assert outcome.differences == ("+X", "-B")
    published[12] = "A X"
    for day in (13, 14, 17, 18):
        settled(small(published, changes, "A B", day), {}, "list_late")
    blocked(small(published, changes, "A B", 19))
    settled(small(published, changes, "A X", 19), {})


def test_an_early_list_waits_for_the_date():
    changes = rows("14 +X -B")
    outcome = small({10: "A B"}, changes, "A X", 12)
    settled(outcome, {}, "list_early")
    assert outcome.differences == ("+B", "-X")


def test_an_archived_list_is_not_late_on_what_happened_since():
    """Wikipedia refused since the 12th: the changes it had announced still apply, each on its
    day, well after the five sessions."""
    changes = rows("13 +X -B", "25 +Y")
    published = {10: "A B"}
    for day, new in ((12, {}), (13, {13: "A X"}), (24, {}), (25, {25: "A X Y"}), (31, {})):
        outcome = small(published, changes, "A B", day, list_read=aug(12))
        settled(outcome, new, "good" if day == 12 else "list_late")
        published |= new
    blocked(small(published, changes, "A B", 31))
    # the five sessions of a change known as late before the refusal stop with the readings
    settled(
        small({10: "A B", 11: "A X"}, rows("11 +X -B"), "A B", 31, list_read=aug(17)),
        {},
        "list_late",
    )
    blocked(small({10: "A B", 11: "A X"}, rows("11 +X -B"), "A B", 31, list_read=aug(18)))
    settled(build(rows("13 +X -B"), "A B", list_read=aug(12)), {3: "A B", 13: "A X"}, "list_late")


def test_early_for_one_change_and_late_for_another_the_same_night():
    """12: X replaced B, not in the list yet. 14: Y replaces C, already in it."""
    changes = rows("12 +X -B", "14 +Y -C")
    outcome = small({10: "A B C"}, changes, "A B Y", 12)
    settled(outcome, {12: "A X C"}, "list_late")
    assert outcome.differences == ("+C", "+X", "-B", "-Y")
    settled(small({10: "A B C", 12: "A C X"}, changes, "A X Y", 13), {}, "list_early")
    settled(small({10: "A B C", 12: "A C X"}, changes, "A X Y", 14), {14: "A X Y"})


def test_a_list_early_by_more_than_the_usual_notice_is_a_conflict():
    """A row with a wrong year would keep the new member out until then, with a tolerated list."""
    listing = members("A X")
    far = (Change(date(2027, 8, 12), "add", "X"), Change(date(2027, 8, 12), "remove", "B"))
    blocked(small({10: "A B"}, far, listing, 12))
    settled(small({10: "A B"}, rows("27 +X -B"), listing, 12), {}, "list_early")  # 11 sessions
    blocked(small({10: "A B"}, rows("28 +X -B"), listing, 12))
    settled(small({10: "A B"}, rows("28 +X -B"), listing, 12, trust_sessions=12), {}, "list_early")


def test_an_unexplained_symbol_is_a_conflict_and_four_are_refused():
    outcome = small({10: "A B"}, (), "A B X", 12)
    blocked(outcome)
    assert outcome.differences == ("-X",)
    blocked(small({10: "A B C"}, (), "A X Y", 12), "refused")
    blocked(small({10: "A B C"}, (), "A C X", 12))
    blocked(small({10: "A B C"}, (), "A X Y", 12, max_unexplained=4))
    # a good change of the day does not go through with it
    blocked(small({10: "A B"}, rows("12 +Y"), "A B X Y", 12))


def test_a_composition_outside_the_bounds_is_refused():
    """Every member but one shown as removed today: the late list would be tolerated."""
    rule = replace(SMALL, low=3, high=4)
    out = night(rule, held({10: "A B C D"}), rows("12 -A -B"), members("A B C D"), 12)
    blocked(out, "refused")
    # share classes count once, as when the list is read
    same = members("A B C D E", same={"B": "A"})
    settled(night(rule, held({10: "A B C D"}), rows("12 +E"), same, 12), {12: "A B C D E"})


# renames ------------------------------------------------------------------------------------------


def test_a_rename_by_cik():
    before, after = members("A OLD"), members("A NEW", same={"NEW": "OLD"})
    outcome = small({10: "A OLD"}, (), after, 13, previous=before)
    settled(outcome, {13: "A NEW"}, "renamed")
    assert applied(outcome) == ["13 +NEW", "13 -OLD"] and outcome.differences == ()
    blocked(small({10: "A OLD"}, (), after, 13))  # nothing says who OLD was
    blocked(small({10: "A OLD"}, (), members("A NEW"), 13, previous=before))
    # two CIKs that differ are an answer: the second opinion is not asked
    two = {"previous": before, "same_company": lambda a, b: True}
    blocked(small({10: "A OLD"}, (), members("A NEW"), 13, **two))


def test_a_rename_without_cik_through_the_daily_source():
    asked = []

    def same_company(old: str, new: str) -> bool:
        asked.append((old, new))
        return (old, new) == ("OLD", "NEW")

    before, after = members("A OLD", cik=False), members("A NEW", cik=False)
    options = {"previous": before, "same_company": same_company}
    outcome = night(SMALL_NDX, held({10: "A OLD"}), (), after, 13, **options)
    settled(outcome, {13: "A NEW"}, "renamed")
    assert asked == [("OLD", "NEW")]
    blocked(night(SMALL_NDX, held({10: "A OLD"}), (), after, 13, previous=before))
    options = {"previous": members("A"), "same_company": same_company}  # SPX, OLD's CIK unknown
    settled(small({10: "A OLD"}, (), members("A NEW"), 13, **options), {13: "A NEW"}, "renamed")


def test_two_renames_the_same_night_are_a_conflict():
    before = members("A OLD OTH")
    after = members("A NEW NTH", same={"NEW": "OLD", "NTH": "OTH"})
    options = {"previous": before, "max_unexplained": 4}
    blocked(small({10: "A OLD OTH"}, (), after, 13, **options))


def test_a_rename_with_a_late_list_for_another_change():
    before, after = members("A B OLD"), members("A B NEW", same={"NEW": "OLD"})
    outcome = small({10: "A B OLD"}, rows("12 +X -B"), after, 13, previous=before)
    settled(outcome, {12: "A OLD X", 13: "A NEW X"}, "renamed")
    assert outcome.differences == ("+X", "-B")


def test_rename_is_not_undone_the_next_night():
    changes = rows("10 +OLD")
    published = {7: "A", 10: "A OLD", 13: "A NEW"}
    for day in (13, 14, 31):
        outcome = small(published, changes, "A NEW", day)
        settled(outcome, {})
        assert outcome.set_aside == ()


def test_the_page_gives_its_own_row_for_a_rename_days_later():
    """OLD -> NEW was seen on the 13th; the page then says since when, as an entry and an exit."""
    published = {10: "A OLD", 13: "A NEW"}
    outcome = small(published, rows("12 +NEW -OLD"), "A NEW", 18)
    settled(outcome, {12: "A NEW"})
    assert applied(outcome) == ["12 +NEW", "12 -OLD"]
    settled(small(published | {12: "A NEW"}, rows("12 +NEW -OLD"), "A NEW", 19), {})
    settled(small(published, rows("13 +NEW -OLD"), "A NEW", 18), {})  # the same day
    # dated after we saw it: the list was early
    outcome = small(published, rows("14 +NEW -OLD"), "A NEW", 18)
    settled(outcome, {13: "A OLD", 14: "A NEW"})
    assert outcome.set_aside == () and withdrawn(outcome) == ["13 +NEW", "13 -OLD"]
    # and the same for a date still to come
    outcome = small(published, rows("20 +NEW -OLD"), "A NEW", 14)
    settled(outcome, {13: "A OLD"}, "list_early")
    settled(small(published | {13: "A OLD"}, rows("20 +NEW -OLD"), "A NEW", 20), {20: "A NEW"})


# several rows, late rows --------------------------------------------------------------------------


def test_in_then_out_within_a_week():
    changes = rows("12 +X", "14 -X")
    settled(small({10: "A"}, changes, "A X", 12), {12: "A X"})
    settled(small({10: "A", 12: "A X"}, changes, "A", 14), {14: "A"})
    settled(small({10: "A", 12: "A X", 14: "A"}, changes, "A", 17), {})
    # both seen at once, the list never showed it: a change by change comparison with what is
    # published would land the entry and forget the exit
    outcome = small({10: "A"}, changes, "A", 17)
    settled(outcome, {12: "A X", 14: "A"})
    assert applied(outcome) == ["12 +X", "14 -X"]
    settled(small({10: "A", 17: "A"}, changes, "A", 17), {12: "A X", 14: "A"})


def test_exit_then_return():
    changes = rows("12 -X", "14 +X")
    settled(small({10: "A X"}, changes, "A", 12), {12: "A"})
    settled(small({10: "A X", 12: "A"}, changes, "A X", 14), {14: "A X"})
    settled(small({10: "A X", 12: "A", 14: "A X"}, changes, "A X", 17), {})
    settled(small({10: "A X"}, changes, "A X", 17), {12: "A", 14: "A X"})
    settled(small({10: "A X"}, changes, "A X", 13), {12: "A"}, "list_late")


def test_row_added_late_restates_from_its_date():
    published = {10: "A B", 14: "A B C", 17: "A C"}
    changes = rows("12 +X", "14 +C", "17 -B")
    outcome = small(published, changes, "A C X", 18)
    settled(outcome, {12: "A B X", 14: "A B C X", 17: "A C X"})
    assert applied(outcome) == ["12 +X"]
    settled(small(published | {12: "A B X", 14: "A B C X", 17: "A C X"}, changes, "A C X", 18), {})


def test_a_late_row_dated_on_a_published_date():
    published = {10: "A B", 14: "A B C", 17: "A C"}
    changes = rows("14 +C +X", "17 -B")
    settled(small(published, changes, "A C X", 18), {14: "A B C X", 17: "A C X"})
    # the first and the newest published dates too
    changes = rows("10 +X", "14 +C", "17 -B")
    everywhere = {10: "A B X", 14: "A B C X", 17: "A C X"}
    outcome = small(published, changes, "A C X", 18)
    settled(outcome, everywhere)
    assert applied(outcome) == ["10 +X"]
    changes = rows("14 +C", "17 -B +X")
    settled(small(published, changes, "A C X", 18), {17: "A C X"})


def test_several_late_rows_for_one_symbol():
    """X out on the 12th and back on the 14th, Y in, out and in again, all read on the 20th."""
    published = {10: "A X", 13: "A B X", 17: "A B C X"}
    changes = rows("12 -X", "14 +X", "11 +Y", "13 +B -Y", "17 +C", "18 +Y")
    outcome = small(published, changes, "A B C X Y", 20)
    expected = {
        11: "A X Y",
        12: "A Y",
        13: "A B",
        14: "A B X",
        18: "A B C X Y",
    }
    settled(outcome, expected)
    assert applied(outcome) == ["11 +Y", "12 -X", "13 -Y", "14 +X", "18 +Y"]
    settled(small(published | expected, changes, "A B C X Y", 20), {})


def test_a_late_row_for_a_symbol_that_has_left():
    """X left on the 14th; nobody knew that it had come in on the 12th."""
    changes = rows("12 +X", "14 +C -X", "17 -B")
    published = {10: "A B", 14: "A B C", 17: "A C"}
    settled(small(published, changes, "A C", 18), {12: "A B X"})
    # the exit had no composition of its own: without one X would stay in for good
    published = {10: "A B", 17: "A"}
    outcome = small(published, rows("12 +X", "14 -X", "17 -B"), "A", 18)
    settled(outcome, {12: "A B X", 14: "A B"})
    assert applied(outcome) == ["12 +X", "14 -X"]


def test_a_date_moved_by_the_page():
    """Published on the 14th, the page now says the 12th, or the 17th."""
    published = {10: "A", 14: "A X"}
    earlier = small(published, rows("12 +X"), "A X", 18)
    settled(earlier, {12: "A X"})
    assert (applied(earlier), withdrawn(earlier)) == (["12 +X"], ["14 +X"])
    later = small(published, rows("17 +X"), "A X", 18)
    settled(later, {14: "A", 17: "A X"})
    assert (applied(later), withdrawn(later)) == (["17 +X"], ["14 +X"])
    assert (earlier.set_aside, later.set_aside) == ((), ())
    # the same change at two dates needs nothing between them: here X left, and came in again
    published = {3: "A", 5: "A X", 10: "A"}
    settled(small(published, rows("10 -X", "14 +X"), "A X", 14), {14: "A X"})
    settled(small(published, rows("10 -X", "14 +X"), "A", 13), {})
    # and an earlier date that is too old to be believed moves nothing
    published = {3: "A", 19: "A X", 21: "A B X"}
    outcome = small(published, rows("4 +X", "21 +B"), "A B X", 21)
    settled(outcome, {})
    assert outcome.set_aside == rows("4 +X")


def test_a_date_moved_too_far_is_not_the_same_change():
    """Eleven sessions between the 5th and the 20th, twelve between the 6th and the 24th."""
    published = {3: "A", 5: "A X"}
    settled(small(published, rows("20 +X"), "A X", 20), {5: "A", 20: "A X"})
    settled(small({3: "A", 6: "A X"}, rows("24 +X"), "A X", 21), {})  # X is in
    settled(small({3: "A", 6: "A X"}, rows("24 +X"), "A", 21), {6: "A"})  # denied by the list


def test_a_closing_postponed_twice():
    """A leaves for X on the 12th, then the 14th, then the 20th. The list follows the page."""
    first, second, third = (12, ["12 +X -A"]), (13, ["14 +X -A"]), (17, ["20 +X -A"])
    out = nights(
        {10: "A B"},
        (*first, "B X"),
        (*second, "A B"),
        (14, second[1], "A B"),
        (*third, "A B"),
        (19, third[1], "B X"),
        (20, third[1], "B X"),
        (31, third[1], "B X"),
    )
    settled(out[0], {12: "B X"})
    settled(out[1], {12: "A B"})
    assert (applied(out[1]), withdrawn(out[1])) == ([], ["12 +X", "12 -A"])
    settled(out[2], {14: "B X"}, "list_late")
    settled(out[3], {14: "A B"})
    settled(out[4], {}, "list_early")
    settled(out[5], {20: "B X"})
    settled(out[6], {})


def test_a_ticker_corrected_the_next_day():
    """ "Y" typed for "X", landed the same evening; the list shows X from the third day."""
    for line in ("12 +Y -A", "12 +Y -Z"):  # one ticker wrong, or both
        out = nights(
            {10: "A B Z"},
            (12, [line], "A B Z"),
            (13, ["12 +X -A"], "A B Z"),
            (14, ["12 +X -A"], "B X Z"),
        )
        settled(out[1], {12: "B X Z"}, "list_late")
        settled(out[2], {})
    assert (applied(out[1]), withdrawn(out[1])) == (["12 +X", "12 -A"], ["12 +Y", "12 -Z"])


@pytest.mark.parametrize("line", ["12 -A", "12 +Z", "12 +Z -A", "11 -A", "12 +Y +Z -A"])
def test_a_false_row_that_lived_one_night(line):
    """Landed the evening it was in the page, with a list "late". The next night both pages agree
    that it did not happen."""
    out = nights(
        {10: "A B"}, (12, [line], "A B"), (13, [], "A B"), (14, [], "A B"), (31, [], "A B")
    )
    day = int(line.split()[0])
    assert out[0].status == "list_late" and list(out[0].compositions) == [aug(day)]
    settled(out[1], {day: "A B"})
    assert withdrawn(out[1]) == applied(out[0]) and applied(out[1]) == []
    settled(out[2], {})
    settled(out[3], {})
    # it comes back with its row
    settled(small({10: "A B", day: "A B"}, rows(line), "A B", 14), out[0].compositions, "list_late")


def test_the_page_cut_in_half_one_night():
    """The rows of 12 August are gone on the 13th and back on the 14th."""
    whole = ["12 +X +Y -A -B"]
    # the list still late: the night cannot tell it from a false row, and the next one heals
    out = nights(
        {10: "A B C"},
        (12, whole, "A B C"),
        (13, [], "A B C"),
        (14, whole, "A B C"),
        (17, whole, "C X Y"),
    )
    settled(out[1], {12: "A B C"})
    settled(out[2], {12: "C X Y"}, "list_late")
    settled(out[3], {})
    # the list up to date: nothing is taken back
    published = {3: "A B C D", 4: "A B C", 12: "C X Y"}
    for day in (12, 13, 31):
        outcome = small(published, (), "C X Y", day)
        settled(outcome, {})
        assert outcome.withdrawn == ()


def test_an_old_change_is_taken_back_by_a_correction_only():
    """Landed on the 5th; twelve sessions later the row is gone and the list shows A again."""
    published = {3: "A B", 5: "B"}
    settled(small(published, (), "A B", 20), {5: "A B"})
    blocked(small(published, (), "A B", 21))
    blocked(small(published, (), "A B", 20, trust_sessions=10))
    settled(small(published, (), "A B", 21, (fix(5, "ignore_remove", "A"),)), {5: "A B"})


def test_the_list_says_nothing_of_what_followed_it():
    """The list was read before the change (Wikipedia gave the other page only): no evidence."""
    published = {10: "A B", 13: "B"}
    blocked(small(published, (), "A B", 14, list_read=aug(12)))
    settled(small(published, (), "A B", 14, list_read=aug(13)), {13: "A B"})


def test_the_list_speaks_of_the_last_change_only():
    """X in on the 12th and out on the 14th. The page loses both rows: that the list lacks X says
    nothing of the entry. If it has X, only the exit did not happen."""
    published = {10: "A", 12: "A X", 14: "A"}
    settled(small(published, (), "A", 17), {})
    settled(small(published, (), "A X", 17), {14: "A X"})
    # a return that the page announces is not that change at another date
    settled(small({10: "A X", 12: "A"}, rows("19 +X"), "A X", 13), {12: "A X"})
    settled(small({10: "A X", 12: "A"}, rows("19 +X"), "A", 13), {})


def test_one_out_and_one_in_go_together():
    """B became Z. The page loses the row, the list has both: nothing says that Z came in beside
    B. With other changes that day each symbol is judged alone."""
    blocked(small({10: "A B", 12: "A Z"}, (), "A B Z", 13))
    settled(small({10: "A B", 12: "A Z"}, (), "A B", 13), {12: "A B"})
    settled(small({10: "A B C", 12: "A Y Z"}, (), "A C Y Z", 13), {12: "A C Y Z"})
    # renamed on the 12th, and the page announces that it leaves, under its old ticker
    published = {10: "A OLD", 12: "A NEW"}
    settled(small(published, rows("20 -OLD"), "A NEW", 13), {})
    blocked(small(published, rows("20 -OLD"), "A NEW", 20))
    # an exit of the same day that the page moves is not one of them
    blocked(small({10: "A B M", 12: "A Z"}, rows("14 -M"), "A B M Z", 13))


def test_changes_withdrawn_one_after_the_other():
    """E left on the 7th and came back on the 14th; of the three rows the page has only that of
    its next exit left. The night after with the same pages gives the same."""
    published = {3: "A E", 7: "A", 14: "A E"}
    outcome = small(published, rows("19 -E"), "A", 17)
    settled(outcome, {7: "A E"}, "list_early")
    settled(small({3: "A E", 7: "A E", 14: "A E"}, rows("19 -E"), "A", 17), {}, "list_early")
    whole = rows("7 -E", "14 +E", "19 -E")  # the page is back
    settled(small({3: "A E", 7: "A E", 14: "A E"}, whole, "A E", 18), {7: "A"})


def test_two_entries_far_apart_miss_an_exit():
    """Both read the same night: from the 5th or from the 17th, X was a member or not in between."""
    changes = rows("5 +X", "17 +X")
    outcome = small({3: "A"}, changes, "A X", 18)
    blocked(outcome)
    assert outcome.set_aside == rows("5 +X")
    changes = rows("5 +X", "10 -X", "17 +X")
    settled(small({3: "A"}, changes, "A X", 18), {5: "A X", 10: "A", 17: "A X"})


def test_two_dates_for_one_entry():
    """The later row counts, as when walking back; what is published stays."""
    changes = rows("12 +X", "14 +X")
    built = build(changes, "A X", since=10, opened=18)
    settled(built, {10: "A", 12: "A", 14: "A X"})
    assert built.contradictions == {2026: 1}
    for published in ({10: "A", 14: "A X"}, {10: "A", 12: "A X"}):
        outcome = small(published, changes, "A X", 18)
        settled(outcome, {})
        assert outcome.contradictions == {2026: 1}
    settled(small({10: "A"}, changes, "A X", 18), {14: "A X"})
    # five sessions apart at most
    published = {3: "A", 5: "A X"}
    settled(small(published, rows("5 +X", "12 +X"), "A X", 14), {})
    blocked(small(published, rows("5 +X", "13 +X"), "A X", 14))


def test_an_old_row_is_not_acted_on_without_a_review():
    """A year typed wrong ("January 5, 2026" in 2027) would rewrite a year of compositions. The
    limit counts from the newest published composition: a conflict does not end by waiting."""
    changes, listing = rows("4 +X -B"), members("A X")
    settled(small({3: "A B", 19: "A B"}, changes, listing, 20), {4: "A X", 19: "A X"})  # 11 later
    published = {3: "A B", 20: "A B"}
    for opened in (20, 21, 31):
        outcome = small(published, changes, listing, opened)
        blocked(outcome)
        assert outcome.set_aside == changes
    # the list does not have it either: today's members are right, the row is counted
    outcome = small(published, changes, "A B", 31)
    settled(outcome, {})
    assert outcome.contradictions == {2026: 2}
    reviewed = (fix(4, "add", "X"), fix(4, "remove", "B"))
    settled(small(published, changes, listing, 31, reviewed), {4: "A X", 20: "A X"})


def test_a_store_that_was_off_for_weeks_catches_up():
    """The limit is on rows older than what is published, not on the age of a row."""
    published = {3: "A B"}
    settled(small(published, rows("4 +X -B"), "A X", 31), {4: "A X"})


def test_changes_before_the_first_published_date_are_never_replayed():
    """A history that begins on 10 August: neither the rows before nor a correction there."""
    changes = rows("5 +OLD", "6 -A", "7 +B -C", "12 +X")
    corrections = (fix(6, "rename", "A", "AA"), fix(7, "ignore_add", "B"))
    outcome = small({10: "A B"}, changes, "A B X", 12, corrections)
    settled(outcome, {12: "A B X"})
    assert outcome.set_aside == ()
    # they still say why a list is late
    settled(small({10: "A B"}, rows("7 +B -C"), "A C", 10), {}, "list_late")
    blocked(small({10: "A B"}, rows("7 +B -C"), "A C", 14))


def test_one_symbol_in_and_out_on_one_day():
    """One row replaces a share class by another under the same ticker (GAS, 2011-12-12): the
    symbol stays what it was."""
    changes = rows("12 +X -X +B")
    settled(small({10: "A X"}, changes, "A B X", 12), {12: "A B X"})
    settled(small({10: "A"}, changes, "A B", 12), {12: "A B"})
    blocked(small({10: "A"}, changes, "A B X", 12))
    built = build(changes, "A B X", since=10, opened=14)
    settled(built, {10: "A X", 12: "A B X"})
    # two share classes, two symbols: nothing special
    settled(small({10: "A UA.C"}, rows("12 +UA -UA.C"), "A UA", 12), {12: "A UA"})


def test_a_change_listed_twice_is_one_change():
    changes = rows("12 +X", "12 +X")
    changes = (changes[0], replace(changes[1], name="X Incorporated"))
    outcome = small({10: "A"}, changes, "A X", 12)
    settled(outcome, {12: "A X"})
    assert applied(outcome) == ["12 +X"]


def test_a_change_dated_on_a_day_without_session():
    """Saturday 15: in force on Monday 17, one session late then, a conflict on Monday 24."""
    changes = rows("15 +X -B")
    settled(small({10: "A B"}, changes, "A B", 14), {})
    settled(small({10: "A B"}, changes, "A X", 14), {}, "list_early")
    settled(small({10: "A B"}, changes, "A B", 17), {15: "A X"}, "list_late")
    published = {10: "A B", 15: "A X"}
    settled(small(published, changes, "A B", 21), {}, "list_late")
    blocked(small(published, changes, "A B", 24))
    settled(small({10: "A B", 17: "A B"}, changes, "A X", 18), {15: "A X", 17: "A X"})


def test_an_exit_and_an_announced_return():
    """X leaves today and comes back on the 19th; the list was not touched."""
    changes = rows("12 -X", "19 +X")
    settled(small({10: "A X"}, changes, "A X", 12), {12: "A"}, "list_late")
    settled(small({10: "A X", 12: "A"}, changes, "A X", 14), {}, "list_late")
    settled(small({10: "A X", 12: "A"}, changes, "A X", 19), {19: "A X"})


def test_a_row_for_a_member_we_know_under_another_ticker():
    """OLD became NEW on the 12th; the page now removes OLD. The composition cannot follow the row
    and the list has not moved yet: "good" would keep a company that has left."""
    published = {10: "A OLD", 12: "A NEW"}
    outcome = small(published, rows("31 -OLD"), "A NEW", 31)
    blocked(outcome)
    assert outcome.set_aside == rows("31 -OLD") and outcome.differences == ()
    fixed = (fix(31, "ignore_remove", "OLD"), fix(31, "remove", "NEW"))
    settled(small(published, rows("31 -OLD"), "A NEW", 31, fixed), {31: "A"}, "list_late")


# corrections --------------------------------------------------------------------------------------


def test_an_ignored_entry_already_published_is_taken_back():
    published = {10: "A", 12: "A X", 14: "A B X"}
    changes = rows("12 +X", "14 +B")
    blocked(small(published, changes, "A B", 20))
    outcome = small(published, changes, "A B", 20, (fix(12, "ignore_add", "X"),))
    settled(outcome, {12: "A", 14: "A B"})
    assert outcome.applied == () and withdrawn(outcome) == ["12 +X"]
    settled(
        small({10: "A", 12: "A", 14: "A B"}, changes, "A B", 20, (fix(12, "ignore_add", "X"),)), {}
    )


def test_an_ignored_exit_already_published_is_taken_back():
    published = {10: "A X", 12: "A", 14: "A B"}
    changes = rows("12 -X", "14 +B")
    fixes = (fix(12, "ignore_remove", "X"),)
    settled(small(published, changes, "A B X", 20, fixes), {12: "A X", 14: "A B X"})
    # with a later exit of its own, X still leaves
    changes = rows("12 -X", "14 +B", "17 -X")
    settled(small(published, changes, "A B", 20, fixes), {12: "A X", 14: "A B X", 17: "A B"})


def test_an_entry_moved_to_another_date():
    """Published on the 12th; a review says the 14th, or the 11th."""
    published = {10: "A", 12: "A X", 17: "A B X"}
    changes = rows("12 +X", "17 +B")
    later = (fix(12, "ignore_add", "X"), fix(14, "add", "X"))
    for fixes in (later, later[1:]):  # a reviewed date replaces the page's without being told
        outcome = small(published, changes, "A B X", 20, fixes)
        settled(outcome, {12: "A", 14: "A X"})
        assert applied(outcome) == ["14 +X"] and outcome.set_aside == ()
    settled(small(published, changes, "A B X", 20, (fix(11, "add", "X"),)), {11: "A X"})


def test_an_ignored_change_on_the_first_date_cannot_be_taken_back():
    """What came before is not known here: the list decides, and --rebuild settles."""
    fixes = (fix(10, "ignore_add", "X"),)
    settled(small({10: "A X"}, rows("10 +X"), "A X", 12, fixes), {})
    blocked(small({10: "A X"}, rows("10 +X"), "A", 12, fixes))


def test_a_rename_reviewed_after_it_was_published():
    """Seen on the 14th, dated the 12th by the company; or the 17th, the list being early."""
    published = {10: "A OLD", 13: "A B OLD", 14: "A B NEW"}
    changes = rows("13 +B")
    outcome = small(published, changes, "A B NEW", 20, (fix(12, "rename", "OLD", "NEW"),))
    settled(outcome, {12: "A NEW", 13: "A B NEW"})
    assert applied(outcome) == ["12 +NEW", "12 -OLD"]
    outcome = small(published, changes, "A B NEW", 20, (fix(17, "rename", "OLD", "NEW"),))
    settled(outcome, {14: "A B OLD", 17: "A B NEW"})
    # the page's own rows for it, dated otherwise, give way
    changes = rows("13 +B", "14 +NEW -OLD")
    outcome = small(published, changes, "A B NEW", 20, (fix(12, "rename", "OLD", "NEW"),))
    settled(outcome, {12: "A NEW", 13: "A B NEW"})
    assert outcome.set_aside == ()
    outcome = small(published, changes, "A B NEW", 20, (fix(17, "rename", "OLD", "NEW"),))
    settled(outcome, {14: "A B OLD", 17: "A B NEW"})


def test_a_correction_older_than_the_history_replaces_nothing_in_it():
    """The shipped file goes back to 2015, a history may begin in 2026."""
    settled(small({10: "A"}, rows("12 +X"), "A X", 12, (fix(5, "add", "X"),)), {12: "A X"})
    fixes = (fix(7, "rename", "OLD", "NEW"),)
    settled(small({10: "A OLD", 12: "A NEW"}, (), "A NEW", 13, fixes), {})


def test_a_correction_against_what_was_published_that_day():
    """Published: X in on the 11th, out on the 12th. Reviewed: it came in on the 12th."""
    published = {10: "A", 11: "A X", 12: "A"}
    settled(small(published, (), "A X", 13, (fix(12, "add", "X"),)), {11: "A", 12: "A X"})
    both = (fix(12, "add", "B"), fix(12, "remove", "B"))  # as one row of the page would say it
    settled(small({10: "A B"}, (), "A B", 13, both), {})


def test_a_ticker_that_goes_back():
    """X came in and was seen as Y the next day; the list has X again."""
    listing = members("A X", same={"Y": "X"})
    previous = members("A Y", same={"Y": "X"})
    published = {10: "A", 12: "A X", 13: "A Y"}
    outcome = small(published, rows("12 +X"), listing, 14, previous=previous)
    settled(outcome, {13: "A X"})  # it never was Y
    # too long ago to be taken back, it is renamed again; the entry of X two days ago is no reason
    # for a late list
    options = {"previous": previous, "trust_sessions": 0}
    outcome = small(published, rows("12 +X"), listing, 14, **options)
    settled(outcome, {14: "A X"}, "renamed")


def test_a_reviewed_rename_the_list_does_not_show_yet():
    fixes = (fix(12, "rename", "OLD", "NEW"),)
    listing = members("A OLD")
    settled(small({10: "A OLD"}, (), listing, 11, fixes), {})
    settled(small({10: "A OLD"}, (), listing, 12, fixes), {12: "A NEW"}, "list_late")
    published = {10: "A OLD", 12: "A NEW"}
    options = {"previous": listing, "same_company": lambda a, b: True}
    settled(small(published, (), listing, 18, fixes, **options), {}, "list_late")
    # and never the way back, which the same company would allow
    blocked(small(published, (), listing, 19, fixes, **options))
    settled(small({10: "A OLD"}, (), "A NEW", 11, fixes), {}, "list_early")


def test_a_rename_of_a_history_built_without_it():
    """The first build had NEW from the start: a night cannot tell since when it was OLD. Today's
    members are right, the correction is reported, --rebuild applies it."""
    published = {3: "A NEW", 31: "A B NEW"}
    changes = rows("5 +OLD", "31 +B")
    fixes = (fix(12, "rename", "OLD", "NEW"),)
    outcome = small(published, changes, "A B NEW", 31, fixes)
    settled(outcome, {})
    assert [c.symbol for c in outcome.set_aside] == ["OLD", "NEW", "OLD"]
    built = build(changes, "A B NEW", fixes, since=3, opened=31)
    settled(built, {3: "A", 5: "A OLD", 12: "A NEW", 31: "A B NEW"})


def test_two_renames_on_one_day_may_pass_a_ticker_on():
    """2016-12-07: UA became UAA and UA.C became UA."""
    fixes = (fix(12, "rename", "UA", "UAA"), fix(12, "rename", "UA.C", "UA"))
    settled(small({10: "A UA UA.C"}, (), "A UA UAA", 12, fixes), {12: "A UA UAA"})
    settled(small({10: "A UA UA.C", 12: "A UA UAA"}, (), "A UA UAA", 12, fixes), {})
    changes = rows("5 +UA.C", "20 -UA -UAA")
    built = build(changes, "A", fixes, since=3, opened=31)
    settled(built, {3: "A UA", 5: "A UA UA.C", 12: "A UA UAA", 20: "A"})


def test_two_renames_in_a_week_reviewed_later():
    """OLD became MID on the 11th and NEW on the 12th; the list showed MID after that."""
    published = {10: "A OLD", 13: "A MID", 17: "A NEW"}
    fixes = (fix(11, "rename", "OLD", "MID"), fix(12, "rename", "MID", "NEW"))
    outcome = small(published, (), "A NEW", 20, fixes)
    settled(outcome, {11: "A MID", 12: "A NEW", 13: "A NEW"})
    assert outcome.set_aside == ()


def test_a_row_for_a_ticker_renamed_that_day():
    fixes = (fix(12, "rename", "OLD", "NEW"),)
    # renamed and out; or another company takes the old ticker
    for changes, listing in ((rows("12 -NEW"), "A"), (rows("12 +OLD"), "A NEW OLD")):
        outcome = small({3: "A OLD"}, changes, listing, 12, fixes)
        settled(outcome, {12: listing})
        settled(small({3: "A OLD", 12: listing, 31: listing}, changes, listing, 31, fixes), {})
        built = build(changes, listing, fixes)
        settled(built, {3: "A OLD", 12: listing})
        assert built.set_aside == ()


def test_a_ticker_renamed_and_taken_that_day_after_its_own_entry():
    """OLD entered on the 6th; on the 12th it becomes NEW, and another company takes OLD. The two
    entries of OLD are not two dates for one: the rename is the exit between them."""
    fixes = (fix(12, "rename", "OLD", "NEW"),)
    changes = rows("6 +OLD", "12 +OLD", "20 -NEW")
    true = {3: "A", 6: "A OLD", 12: "A NEW OLD", 20: "A OLD"}
    built = build(changes, "A OLD", fixes)
    settled(built, true)
    assert built.set_aside == ()
    settled(small(true, changes, "A OLD", 31, fixes), {})
    # night after night, and when the entry of the other company is a correction
    last = nights({3: "A"}, (6, ("6 +OLD",), "A OLD"), (12, ("6 +OLD", "12 +OLD"), "A NEW OLD"),
                  corrections=fixes)  # fmt: skip
    assert [o.compositions for o in last] == [held({6: "A OLD"}), held({12: "A NEW OLD"})]
    fixes += (fix(12, "add", "OLD"),)
    settled(build(rows("6 +OLD", "20 -NEW"), "A OLD", fixes), true)
    settled(small(true, rows("6 +OLD", "20 -NEW"), "A OLD", 31, fixes), {})


def test_corrections_of_another_index_are_not_read():
    other = replace(fix(12, "remove", "A"), index_code="NDX")
    settled(small({10: "A B"}, (), "A B", 12, (other,)), {})


# the first build ----------------------------------------------------------------------------------


def test_first_build_walks_back_from_the_list():
    outcome = build(rows("3 +A", "12 +X -B", "14 +C"), "A C X")
    settled(outcome, {3: "A B", 12: "A X", 14: "A C X"})
    assert applied(outcome) == ["3 +A", "12 +X", "12 -B", "14 +C"]
    assert (outcome.differences, outcome.contradictions, outcome.set_aside) == ((), {}, ())


def test_first_build_late_and_early():
    changes = rows("27 +X -B")
    settled(build(changes, "A B"), {3: "A B", 27: "A X"}, "list_late")  # 27, 28, 31
    settled(build(changes, "A X", opened=26), {3: "A B"}, "list_early")
    # announced in and out again, not in the list: nothing to explain
    changes = rows("24 +P +Q +R +S", "25 -P -Q -R -S")
    settled(build(changes, "A", opened=12), {3: "A"})
    # a change before the first date held explains the list as well
    settled(build(rows("27 +X -B"), "A B", since=31), {31: "A X"}, "list_late")


def test_first_build_does_not_publish_a_recent_disagreement():
    """Seven sessions late: today's list alone would give yesterday's members, and "good"."""
    changes = rows("21 +X -B")
    blocked(build(changes, "A B"))
    assert build(changes, "A B").set_aside == rows("21 +X -B")
    blocked(build(changes, "A B", since=31))
    # an old one is a contradiction, counted, and the list is right
    outcome = build(rows("10 +X", "28 +C"), "A C")
    settled(outcome, {3: "A", 10: "A", 28: "A C"})
    assert outcome.contradictions == {2026: 1} and outcome.set_aside == rows("10 +X")
    again = small({3: "A", 10: "A", 28: "A C"}, rows("10 +X", "28 +C"), "A C", 31)
    settled(again, {})
    assert again.contradictions == {2026: 1}


def test_first_build_with_a_wrong_year():
    """The list has X and not B, the page says next year: neither can be told wrong."""
    far = (Change(date(2027, 8, 12), "add", "X"), Change(date(2027, 8, 12), "remove", "B"))
    blocked(build(far, "A X"))
    settled(build(far, "A B"), {3: "A B"})


def test_first_build_refuses_a_correction_that_does_not_fit():
    blocked(build((), "A B", (fix(5, "rename", "OLD", "NEW"),)))
    blocked(build((), "A B", (fix(5, "add", "X"),)))
    blocked(build(rows("31 +C"), "A B C", (fix(5, "add", "X"),)))  # however old it is
    settled(build((), "A B", (fix(5, "add", "B"),)), {3: "A", 5: "A B"})


def test_first_build_compares_the_entry_dates_of_the_list():
    def dated(**added: int):
        return tuple(replace(m, added=aug(added.get(m.symbol, 1))) for m in members("A B X"))

    changes = rows("12 +X")
    settled(build(changes, dated(X=12), since=10), {10: "A B", 12: "A B X"})
    for fine in (dated(X=14), dated(X=12, B=10)):  # a few days apart; not after the first date
        assert build(changes, fine, since=10).undated == ()
    outcome = build(changes, dated(X=12, B=24), since=10)
    blocked(outcome, "refused")
    assert [m.symbol for m in outcome.undated] == ["B"]
    outcome = build(changes, dated(X=12, B=24), since=10, max_undated=0.5)
    settled(outcome, {10: "A B", 12: "A B X"})
    assert [m.symbol for m in outcome.undated] == ["B"]
    # the page's row is a few days before the first date: OKTA, 10-30 in one, 11-04 in the other
    outcome = build(rows("7 +X"), dated(X=12), since=10)
    settled(outcome, {10: "A B X"})
    assert outcome.undated == ()


def test_first_build_outside_the_bounds_is_refused():
    rule = replace(SMALL, low=3, high=4)
    blocked(build(rows("12 -A -B"), "A B C D", opened=12, rule=rule), "refused")


# arguments ----------------------------------------------------------------------------------------


def test_arguments_that_make_no_sense():
    with pytest.raises(ValueError, match="first_build"):
        small({}, (), "A", 12)
    with pytest.raises(ValueError, match="2026-08-14"):  # an older run on a newer store
        small({10: "A", 14: "A"}, (), "A", 12)
    with pytest.raises(ValueError, match="not a session"):
        small({10: "A"}, (), "A", 15)
    with pytest.raises(ValueError, match="after"):
        build((), "A", since=20, opened=12)
    for bad in ({"lag_sessions": -1}, {"trust_sessions": -1}):
        with pytest.raises(ValueError, match="sessions"):
            small({10: "A"}, (), "A", 12, **bad)


# --- whole histories ------------------------------------------------------------------------------


def shown(truth: Mapping[date, frozenset[str]], day: date) -> frozenset[str]:
    return truth[max(d for d in truth if d <= day)]


def invented(dice: random.Random) -> tuple[dict[date, frozenset[str]], list[Change]]:
    """A true history over six weeks, with rename-free entries and exits, some at a weekend."""
    state = set("ABCDEF")
    truth = {date(2026, 7, 20): frozenset(state)}
    changes = []
    for n in range(1, 42):
        day = date(2026, 7, 20) + timedelta(days=n)
        if dice.random() > 0.35:
            continue
        for symbol in dice.sample("ABCDEFGHIJ", dice.choice((1, 1, 2, 3))):
            kind = "remove" if symbol in state else "add"
            (state.remove if kind == "remove" else state.add)(symbol)
            changes.append(Change(day, kind, symbol))
        truth[day] = frozenset(state)
    return truth, changes


def same_history(a: Mapping[date, Iterable[str]], b: Mapping[date, Iterable[str]]) -> bool:
    return all(shown(a, d) == shown(b, d) for d in {*a, *b})


@pytest.mark.parametrize("seed", range(40))
def test_nights_with_late_pages_end_on_the_true_history(seed):
    """Each row reaches the page up to 4 days late, each change the list up to 4 days late or 3
    early. Whatever the order, no night publishes a member the pages did not give, and the
    published history ends equal to the true one, itself equal to a first build on the last day."""
    dice = random.Random(seed)
    truth, changes = invented(dice)
    row_delay = {c: dice.choice((-9, -9, 0, 1, 4)) for c in changes}
    list_delay = {d: dice.choice((-3, 0, 0, 1, 4)) for d in truth}
    published = {date(2026, 7, 20): truth[date(2026, 7, 20)]}
    day, last = date(2026, 7, 20), date(2026, 9, 11)
    conflicts = 0
    while day <= last:
        if day.weekday() < 5 and day != date(2026, 9, 7):  # Labor Day
            page = tuple(c for c in changes if c.effective + timedelta(row_delay[c]) <= day)
            listing = set(published[date(2026, 7, 20)])
            for c in changes:
                if c.effective + timedelta(list_delay[c.effective]) <= day:
                    (listing.add if c.kind == "add" else listing.discard)(c.symbol)
            outcome = night(SMALL, published, page, members(" ".join(sorted(listing))), day)
            conflicts += outcome.status in ("conflict", "refused")
            if outcome.compositions:
                assert min(outcome.compositions) >= min(published)
                published |= outcome.compositions
                again = night(SMALL, published, page, members(" ".join(sorted(listing))), day)
                assert (again.status, again.compositions) == (outcome.status, {})
        day += timedelta(days=1)
    assert outcome.status == "good" and same_history(published, truth)
    listing = members(" ".join(sorted(listing)))
    built = build(changes, listing, since=date(2026, 7, 20), opened=last)
    assert built.status == "good" and same_history(built.compositions, truth)


def test_the_night_after_a_first_build_changes_nothing():
    """Rows and lists at random: what the first build accepts, the next night accepts as it is,
    and what it leaves aside does not come back."""
    accepted = 0
    for seed in range(1500):
        dice = random.Random(seed)
        days = [date(2026, 7, 20) + timedelta(days=n) for n in range(43)]
        changes = tuple(
            Change(dice.choice(days), dice.choice(("add", "remove")), dice.choice("ABCDEFGH"))
            for _ in range(dice.randint(0, 14))
        )
        listing = members(" ".join(dice.sample("ABCDEFGH", dice.randint(2, 8))))
        options = {"opened": aug(21), "trust_sessions": dice.choice((0, 3, 11))}
        since = dice.choice(days[:20])
        built = build(changes, listing, since=since, **options)
        if built.compositions:
            accepted += 1
            again = night(SMALL, built.compositions, changes, listing, **options)
            assert (again.status, again.compositions) == (built.status, {}), seed
            assert again.set_aside == built.set_aside, seed
    assert accepted > 300


# --- the corrections file -------------------------------------------------------------------------

HEADER = "index_code,effective,action,symbol,new_symbol,reference\n"


def test_an_operator_adds_rows(tmp_path):
    path = tmp_path / "mine.csv"
    shipped = load_corrections()
    last = [c for c in shipped if c.action == "rename"][-1]
    path.write_text(
        "\ufeff"  # as a spreadsheet saves it
        + HEADER
        + "NDX,2026-08-12,ignore_add,BRK.B,,https://example.com/a\n"
        + f"SPX,{last.effective},rename,{last.symbol},{last.new_symbol},r\n",  # shipped since
        encoding="utf-8",
    )
    assert load_corrections(path) == (
        *shipped,
        Correction("NDX", aug(12), "ignore_add", "BRK.B", None, "https://example.com/a"),
    )


@pytest.mark.parametrize(
    ("line", "reason"),
    [
        ("SXXP,2026-08-12,add,X,,r", "index_code"),
        ("SPX,12/08/2026,add,X,,r", "effective"),
        ("SPX,20260812,add,X,,r", "effective"),
        ("SPX,2026-08-12,replace,X,,r", "action"),
        ("SPX,2026-08-12,add,X,,", "reference"),
        ("SPX,2026-08-12,add,x,,r", "symbol"),
        ("SPX,2026-08-12,rename,X,,r", "new_symbol"),
        ("SPX,2026-08-12,rename,X,X,r", "new_symbol"),
        ("SPX,2026-08-12,add,X,Y,r", "new_symbol"),
        ("SPX,2026-08-12,add,X", "cells"),
        ("SPX,2026-08-12,add,X,,r,more", "cells"),
    ],
)
def test_corrections_file(tmp_path, line, reason):
    path = tmp_path / "mine.csv"
    path.write_text(HEADER + "SPX,2026-08-12,add,OK,,r\n" + line + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match=rf"mine\.csv.*row 2.*{reason}") as exc:
        load_corrections(path)
    assert "row 1" not in str(exc.value)


def test_corrections_file_lists_every_bad_row(tmp_path):
    path = tmp_path / "mine.csv"
    path.write_text(HEADER + "SPX,x,add,X,,r\nSPX,2026-08-12,add,X,,r\nSPX,2026-08-12,no,X,,r\n")
    with pytest.raises(ValueError, match="row 1.*row 3"):
        load_corrections(path)
    path.write_text("index_code,effective,action,symbol,reference\n")
    with pytest.raises(ValueError, match="new_symbol"):
        load_corrections(path)
    # one ticker given to two companies on one day, or one company two new tickers
    for line in ("SPX,2026-08-12,rename,B,X,r", "SPX,2026-08-12,rename,A,Y,r"):
        path.write_text(HEADER + "SPX,2026-08-12,rename,A,X,r\n" + line + "\n")
        with pytest.raises(ValueError, match="row 2.*another rename"):
            load_corrections(path)
