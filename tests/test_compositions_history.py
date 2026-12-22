"""The history of the S&P 500 since 2015 with the corrections shipped in the package (chantier 7,
task 8), on the real tables of ``tests/fixtures/wikipedia``.

The page of changes keeps the ticker of the day for an entry or an exit, and says nothing of a
company that changes its ticker or is replaced by the one it merges into: the list then shows
today's ticker, and the walk back would carry it into the past. Each correction has a public
reference that states its date."""

from datetime import date, timedelta
from itertools import pairwise

import pytest
from test_compositions_links import Nights, missing
from test_compositions_timeline import NDX, SINCE_2015, SPX, night, real

from market_data.compositions.links import cut_days
from market_data.compositions.step import members_by_year
from market_data.compositions.timeline import Outcome, first_build, load_corrections

SHIPPED = load_corrections()
SPX_RENAMES = [c for c in SHIPPED if c.index_code == "SPX" and c.action == "rename"]


@pytest.fixture(scope="module")
def pages():
    return real(SPX, "members", SPX.members_title), real(SPX, "changes", SPX.changes_title)


@pytest.fixture(scope="module")
def built(pages) -> Outcome:
    return first_build(SPX, *pages, SHIPPED, **SINCE_2015)


def in_force(built: Outcome, day: str | date) -> frozenset[str]:
    day = date.fromisoformat(day) if isinstance(day, str) else day
    return built.compositions[max(d for d in built.compositions if d <= day)]


# --- the file -------------------------------------------------------------------------------------


def test_the_shipped_file():
    order = [(c.index_code, c.effective) for c in SHIPPED]
    assert order == sorted(order)
    pages = [c.reference.partition(" ") for c in SHIPPED]
    assert all(page.startswith("https://") for page, _, _ in pages)
    # one page gives the ticker and not the index date: its row says so
    assert [c.symbol for c, (_, _, note) in zip(SHIPPED, pages, strict=True) if note] == ["BHGE"]
    assert not [c for c in SHIPPED if "wikipedia" in c.reference]
    assert {c.index_code for c in SHIPPED} == {"SPX", "NDX"}
    assert min(c.effective for c in SHIPPED) >= date(2015, 1, 1)


def test_a_rename_of_a_member_of_both_indices_is_reviewed_for_both(built):
    """Reviewed for one only, the other would hold the new ticker before its day, and the links
    could not tell whose it was then. The Nasdaq-100 members of today that changed ticker while
    they were in it."""
    listed = {m.symbol for m in real(NDX, "members", NDX.members_title)}
    both = {(c.effective, c.symbol, c.new_symbol) for c in SPX_RENAMES if c.new_symbol in listed}
    # Baker Hughes became BKR in 2019 and entered the Nasdaq-100 later
    both -= {(date(2019, 10, 18), "BHGE", "BKR")}
    ndx = [c for c in SHIPPED if c.index_code == "NDX"]
    assert {(c.effective, c.symbol, c.new_symbol) for c in ndx} == both
    assert {c.new_symbol for c in ndx} == {"META", "BKNG"}


# --- the S&P 500 ----------------------------------------------------------------------------------


def test_no_contradiction_since_2015(pages, built):
    assert (built.status, built.contradictions, built.set_aside) == ("list_late", {}, ())
    # The list dates their entry in 2016, 2017 and 2019; an S&P 500 fund held the three at the end
    # of September 2015 already. The compositions have them from the start.
    assert [m.symbol for m in built.undated] == ["D", "SRE", "TROW"]
    assert {"D", "SRE", "TROW"} <= in_force(built, "2015-01-02")
    assert {len(members) for members in built.compositions.values()} <= set(range(500, 508))
    # the pages again, the night after: nothing to add, nothing to restate
    again = night(SPX, built.compositions, pages[1], pages[0], date(2026, 12, 22), SHIPPED)
    assert (again.status, again.compositions, again.set_aside) == ("list_late", {}, ())


def test_every_rename_happens_on_its_day(built):
    """The old ticker until the day before, the new one from the day, at the same place. The few
    that both sides hold were taken over on that very day (Under Armour, Fox)."""
    taken_over = {"UA", "FOX", "FOXA"}
    for c in SPX_RENAMES:
        before, after = (
            in_force(built, c.effective - timedelta(days=1)),
            in_force(built, c.effective),
        )
        assert c.symbol in before and c.new_symbol in after, c
        assert c.symbol not in after or c.symbol in taken_over, c
        assert c.new_symbol not in before or c.new_symbol in taken_over, c


@pytest.mark.parametrize(
    ("day", "there", "not_there"),
    [
        # Allergan and Actavis, then Actavis alone, then under the name and ticker of Allergan
        ("2015-03-20", "ACT AGN", ""),
        ("2015-03-23", "ACT", "AGN"),
        ("2015-06-15", "AGN", "ACT"),
        ("2020-05-12", "", "ACT AGN"),
        # MeadWestvaco, WestRock, Smurfit Westrock: three companies, never two at a time
        ("2015-07-01", "MWV", "WRK SW"),
        ("2015-07-02", "WRK", "MWV SW"),
        ("2024-07-05", "WRK", "MWV SW"),
        ("2024-07-08", "SW", "MWV WRK"),
        # the class B of Twenty-First Century Fox from September 2015; Fox Corporation in 2019
        ("2015-09-18", "FOXA", "FOX NWS CMCSK TFCF TFCFA"),
        ("2015-09-21", "FOX NWS CMCSK FOXA", "TFCF TFCFA"),
        ("2019-03-19", "FOX FOXA TFCF TFCFA", ""),
        ("2019-03-20", "FOX FOXA", "TFCF TFCFA"),
        # Under Armour: class A alone, class C too, then the tickers move
        ("2016-04-07", "UA", "UA.C UAA"),
        ("2016-04-08", "UA UA.C", "UAA"),
        ("2016-12-07", "UA UAA", "UA.C"),
        ("2022-06-21", "", "UA UAA UA.C"),
        # Baker Hughes entered as BHGE, whatever the page says
        ("2017-07-06", "BHI", "BHGE BKR"),
        ("2017-07-07", "BHGE", "BHI BKR"),
        ("2019-10-18", "BKR", "BHGE"),
        # there and back
        ("2023-06-06", "FISV", "FI"),
        ("2023-06-07", "FI", "FISV"),
        ("2025-11-11", "FISV", "FI"),
        # twice or more
        ("2019-11-04", "SYMC HCP CBS", "NLOK GEN PEAK DOC VIAC"),
        ("2019-12-05", "NLOK PEAK VIAC", "SYMC HCP CBS VIAB PARA"),
        ("2026-12-21", "GEN DOC SKYD", "NLOK PEAK PARA PSKY"),
        # Ingersoll-Rand became Trane, and the ticker IR went to another company the day after
        ("2020-02-28", "IR", "TT"),
        ("2020-03-02", "TT", "IR"),
        ("2020-03-03", "IR TT", ""),
        # what the three first asked for
        ("2021-09-20", "CDAY", "DAY"),
        ("2018-06-20", "FLT", "CPAY"),
        ("2017-06-19", "RE", "EG"),
    ],
)  # fmt: skip
def test_the_tickers_of_the_time(built, day, there, not_there):
    members = in_force(built, day)
    assert set(there.split()) <= members and not set(not_there.split()) & members


@pytest.mark.parametrize(
    ("page", "true", "entries", "exits"),
    [
        ("2015-06-11", "2015-06-12", "QRVO", "LO"),
        ("2015-07-08", "2015-07-09", "AAP", "FDO"),
        ("2015-08-28", "2015-08-31", "ATVI", "PLL"),
        ("2015-09-02", "2015-09-03", "UAL", "HSP"),
        ("2015-09-18", "2015-09-21", "CMCSK FOX NWS", ""),
        ("2015-10-07", "2015-10-08", "VRSK", "JOY"),
        ("2015-12-01", "2015-11-30", "CSRA", ""),  # CSC leaves the day after, as the page says
        ("2016-06-22", "2016-06-24", "FBHS", "CVC"),
        ("2016-07-05", "2016-07-06", "", "CPGX"),
        ("2016-09-22", "2016-09-23", "COO", "HOT"),
        ("2016-09-30", "2016-10-03", "COTY", "DO"),
        ("2019-04-02", "2019-04-03", "", "BHF"),
        ("2026-10-30", "2026-11-04", "OKTA", "KVUE"),
    ],
)
def test_the_dates_of_the_index_provider(pages, built, page, true, entries, exits):
    """The page dates some changes on the day of the notice, or on the session at whose close they
    happen: a change is in force from the next opening."""
    given = {(c.effective.isoformat(), c.kind, c.symbol) for c in pages[1]}
    true, came, left = date.fromisoformat(true), set(entries.split()), set(exits.split())
    assert {(page, "add", s) for s in came} | {(page, "remove", s) for s in left} <= given
    before, after = in_force(built, true - timedelta(days=1)), in_force(built, true)
    assert came <= after - before and left <= before - after


def test_every_first_date_gives_the_same_history(pages, built):
    """Whatever the first date, a composition is the one of the history since 2015."""
    for year in range(2015, 2027):
        for month in (4, 10):
            since = date(year, month, 5)
            some = first_build(SPX, *pages, SHIPPED, **SINCE_2015 | {"since": since})
            assert (some.status, some.contradictions) == ("list_late", {}), since
            assert some.compositions[since] == in_force(built, since)
            later = {d: m for d, m in some.compositions.items() if d > since}
            assert later == {d: m for d, m in built.compositions.items() if d > since}


def test_a_history_built_before_the_corrections(pages):
    """The S&P 500 is in conflict every night, until it is built again; the Nasdaq-100 goes on, its
    old members under the later ticker."""
    before = tuple(c for c in SHIPPED if c.symbol == "SATS")
    nasdaq = real(NDX, "members", NDX.members_title), real(NDX, "changes", NDX.changes_title)
    for rule, listed, status in ((SPX, pages, "conflict"), (NDX, nasdaq, "good")):
        old = first_build(rule, *listed, before, **SINCE_2015).compositions
        for day in (22, 23):
            again = night(rule, old, listed[1], listed[0], date(2026, 12, day), SHIPPED)
            assert (again.status, again.compositions) == (status, {}), rule.index_code


def test_how_far_back_a_first_build_goes(pages):
    """The page lacks too many of the entries that the list dates before 2011."""
    for year, status in ((2009, "refused"), (2010, "refused"), (2011, "list_late")):
        since = {"since": date(year, 1, 5)}
        assert first_build(SPX, *pages, SHIPPED, **SINCE_2015 | since).status == status, year


def test_the_tickers_that_changed_hands_inside_the_index(pages, built):
    """ACE took the ticker of the Chubb it bought, Tyco that of Johnson Controls: the composition
    does not change, the company does. Under Armour and Fox: by their renames. Nothing else: the
    date of the page that a correction replaces is no such day."""
    cuts = cut_days(
        {"SPX": built.compositions}, {"SPX": pages[1]}, SHIPPED, opened=date(2026, 12, 21)
    )
    days = "2016-01-15 2016-09-06 2016-12-07 2019-03-19"
    assert sorted(map(str, cuts["SPX"])) == days.split()
    for day, symbol, old in (("2016-01-15", "CB", "ACE"), ("2016-09-06", "JCI", "TYC")):
        before = in_force(built, date.fromisoformat(day) - timedelta(days=1))
        assert {symbol, old} <= before and symbol in in_force(built, day)


# --- its instruments ------------------------------------------------------------------------------


def company(symbol: str, day: date) -> str:
    """Today's ticker of the company that has ``symbol`` on ``day``, through the renames."""
    for c in SPX_RENAMES:  # by date
        if c.effective > day and c.symbol == symbol:
            symbol, day = c.new_symbol, c.effective
    return symbol


def test_the_links_of_a_store_that_starts_in_2024(pages, built):
    """The daily source of a user: its tickers since January 2024, each with its company. A member
    that left before has none; nobody is given the instrument of another company."""
    prices = date(2024, 1, 2)
    windows = []
    for start, end in pairwise([prices, *(d for d in built.compositions if d > prices), None]):
        for symbol in in_force(built, start):
            windows.append((symbol, company(symbol, start), start, end))
    daily = {}
    for symbol, who, start, end in windows:  # one row a company and ticker
        first = daily.get((symbol, who), (start,))[0]
        daily[symbol, who] = first, end
    lines = [f"{s} {who} {a} {b or ''}" for (s, who), (a, b) in daily.items()]
    # the tickers of the past that are another company's now
    left = set().union(*built.compositions.values()) - {symbol for symbol, _ in daily}
    assert len(left) > 200
    lines += [f"{symbol} other-{symbol} {prices}" for symbol in sorted(left)]
    # the owners of three of today's before: a real estate trust, a bond fund, an ETF
    lines += [
        "DOC other-doc 2024-01-02 2024-03-04",
        "BNY other-bny 2024-01-02 2026-05-21",
        "META other-meta 2021-06-30 2022-01-31",
    ]
    nights = Nights()
    nights.daily(*lines)
    listed = {"SPX": built.compositions, "NDX": {date(2015, 1, 2): frozenset({"FB", "PCLN"})}}
    listed["NDX"] |= {
        date(2018, 2, 27): frozenset({"FB", "BKNG"}),
        date(2022, 6, 9): frozenset({"META", "BKNG"}),
    }
    links = nights.link(listed, renames=SHIPPED, changes={"SPX": pages[1]})
    assert all(end is not None and end <= prices for _, _, end in links.unresolved)

    def who(day: str, symbols: str) -> list[str | None]:
        read = {
            s: w for _, s, w in nights.read_back({"SPX": listed["SPX"]}, [date.fromisoformat(day)])
        }
        return [read[s] for s in symbols.split()]

    # the README's figures for the survivors: the members of the year, those without instrument
    years = members_by_year({"SPX": built.compositions}, links, SINCE_2015["opened"])["SPX"]
    assert {year: years[year] for year in (2015, 2019, 2023)} == {
        2015: (534, 175),
        2019: (538, 93),
        2023: (522, 15),
    }
    assert [years[year][1] for year in (2024, 2025, 2026)] == [0, 0, 0]
    today = nights.read_back({"SPX": listed["SPX"]}, [SINCE_2015["opened"]])
    assert len(today) == 503 and None not in {held for _, _, held in today}
    assert who("2016-06-30", "FB PCLN HCP BK CBS FISV SYMC UA UA.C") == [
        "META", "BKNG", "DOC", "BNY", "PARA", "FISV", "GEN", None, None
    ]  # fmt: skip
    # another company since: a merger, a ticker that changed hands
    assert who("2015-06-30", "MWV PX MYL CB JCI AGN") == [None] * 6
    assert who("2016-12-30", "WRK CB JCI") == ["WRK", "CB", "JCI"]
    assert who("2026-12-21", "SW LIN VTRS DOC BNY META SKYD") == [
        "SW", "LIN", "VTRS", "DOC", "BNY", "META", "SKYD"
    ]  # fmt: skip
    assert not [part for part in missing(links) if part.startswith(("META", "BKNG", "DOC", "BNY"))]


# --- the Nasdaq-100 -------------------------------------------------------------------------------


def test_the_nasdaq_members_that_changed_ticker():
    listed = real(NDX, "members", NDX.members_title), real(NDX, "changes", NDX.changes_title)
    built = first_build(NDX, *listed, SHIPPED, **SINCE_2015)
    assert (built.status, built.set_aside) == ("good", ())
    again = night(NDX, built.compositions, listed[1], listed[0], date(2026, 12, 22), SHIPPED)
    assert (again.status, again.compositions, again.set_aside) == ("good", {}, ())
    assert {"FB", "PCLN"} <= in_force(built, "2018-02-26")
    assert {"FB", "BKNG"} <= in_force(built, "2018-02-27")
    assert {"META", "BKNG"} <= in_force(built, "2022-06-09")
    assert not {"META", "BKNG"} & in_force(built, "2015-01-02")
