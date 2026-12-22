"""Members and dated changes read from the Wikipedia tables (chantier 7, task 2).

The real tables are in ``tests/fixtures/wikipedia`` (README there); the small ones are invented,
with the headers of the real pages."""

import re
from collections import Counter
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from market_data.compositions.pages import (
    INDEX_PAGES,
    Change,
    Listed,
    Page,
    PageError,
    parse_changes,
    parse_members,
)

FIXTURES = Path(__file__).parent / "fixtures" / "wikipedia"
SPX, NDX = INDEX_PAGES["SPX"], INDEX_PAGES["NDX"]
NOW = datetime(2026, 12, 21, 21, 16, tzinfo=UTC)


def page(html: str, title: str = SPX.changes_title, revision: int = 7) -> Page:
    return Page(title=title, revision=revision, fetched_at=NOW, html=html)


def real(name: str) -> str:
    return (FIXTURES / f"{name}.html").read_text(encoding="utf-8")


def spx_members(html: str | None = None):
    return parse_members(
        page(real("spx_members") if html is None else html, SPX.members_title, 1392475295), SPX
    )


def spx_changes(html: str | None = None):
    return parse_changes(
        page(real("spx_changes") if html is None else html, SPX.changes_title, 1391748949), SPX
    )


# --- the real S&P 500 tables ----------------------------------------------------------------------


def test_spx_members():
    members = spx_members()
    symbols = [m.symbol for m in members]
    assert len(symbols) == len(set(symbols)) == 503
    assert len({m.cik for m in members}) == 500
    assert {"BRK.B", "BF.B", "ARE", "MOS"} <= set(symbols)
    assert not {"LNG", "ROIV"} & set(symbols)
    assert members[0] == Listed("MMM", "3M", "0000066740", date(1957, 3, 4))


def test_spx_changes():
    changes = spx_changes()
    assert changes == tuple(sorted(changes))
    assert [c for c in changes if c.effective == date(2026, 12, 21)] == [
        Change(date(2026, 12, 21), "add", "LNG", "Cheniere Energy"),
        Change(date(2026, 12, 21), "add", "ROIV", "Roivant Sciences"),
        Change(date(2026, 12, 21), "remove", "ARE", "Alexandria Real Estate Equities"),
        Change(date(2026, 12, 21), "remove", "MOS", "Mosaic"),
    ]
    # two rows that day: one with a removal only
    assert [(c.kind, c.symbol) for c in changes if c.effective == date(2026, 10, 6)] == [
        ("add", "TWLO"),
        ("remove", "CTVA"),
        ("remove", "WBD"),
    ]
    assert len([c for c in changes if date(2015, 1, 1) <= c.effective <= date(2026, 12, 20)]) == 517
    assert len(changes) == 788


def test_rows_without_refs():
    changes = {(c.effective, c.kind, c.symbol, c.name) for c in spx_changes()}
    assert {
        (date(2016, 11, 1), "add", "ARNC", "Arconic"),
        (date(2016, 11, 1), "remove", "AA", "Alcoa"),
        (date(2015, 3, 23), "add", "SLG", "SL Green Realty"),
        (date(2015, 3, 23), "remove", "NBR", "Nabors Industries"),
    } <= changes


def test_table_markup_left_in_a_ticker_cell_is_not_part_of_it():
    """2011-10-31: the page shows "ITT |"."""
    assert Change(date(2011, 10, 31), "remove", "ITT", "ITT") in spx_changes()


def swap(html: str, first: int, second: int) -> str:
    """Two cells exchanged in every row that has both."""

    def row(match: re.Match) -> str:
        cells = re.findall(r"<t[dh][^>]*>.*?</t[dh]>", match[0], re.S)
        if len(cells) > max(first, second):
            cells[first], cells[second] = cells[second], cells[first]
        return "<tr>" + "".join(cells) + "</tr>"

    return re.sub(r"<tr>.*?</tr>", row, html, flags=re.S)


def test_columns_by_name():
    swapped = swap(real("spx_members"), 0, 6)  # Symbol and CIK
    assert "<tr><td>0000066740</td><td>3M</td>" in swapped
    assert spx_members(swapped) == spx_members()

    html = real("spx_changes")
    head, body = html.split("</tr>\n<tr><td>", 1)
    # Ticker and Security of the additions, on the second header line and in the rows
    head = head.replace("<th>Ticker</th><th>Security</th>", "<th>Security</th><th>Ticker</th>", 1)
    swapped = head + "</tr>\n" + swap("<tr><td>" + body, 1, 2)
    assert "<td>December 21, 2026</td><td>Cheniere Energy</td><td>LNG</td>" in swapped
    assert spx_changes(swapped) == spx_changes()


def test_empty_ticker_is_empty():
    symbols = {c.symbol for c in spx_changes()}
    assert not {"", "NAN"} & symbols
    on = [(c.kind, c.symbol) for c in spx_changes() if c.effective == date(2026, 10, 1)]
    assert on == [("add", "VYLR")]


def half_the_rows(html: str) -> str:
    rows = html.splitlines()
    return "\n".join(rows[:3] + rows[3:-1:2] + rows[-1:])


@pytest.mark.parametrize(
    ("read", "damage", "reason"),
    [
        (spx_members, lambda t: "<p>moved</p>", "no table"),
        (spx_changes, lambda t: "<p>moved</p>", "no table"),
        (spx_members, lambda t: t.replace("<th>CIK</th>", "<th>Id</th>"), "column 'cik'"),
        (spx_members, lambda t: t.replace("<th>Symbol</th>", "<th>Code</th>"), "column 'symbol'"),
        (
            spx_changes,
            lambda t: t.replace('<th colspan="2">Removed</th>', '<th colspan="2">Out</th>'),
            "column 'removed ticker'",
        ),
        (spx_changes, lambda t: t[: t.index("<tr><td>")] + "</table>", "no dated row"),
        (spx_members, lambda t: t[: t.index("<tr><td>")] + "</table>", "0 companies"),
        (spx_members, half_the_rows, r"25\d companies, expected 495 to 505"),
        (spx_changes, lambda t: t.replace("March 23, 2015", "March 2015", 1), "'March 2015'"),
        (spx_changes, lambda t: t.replace("March 23, 2015", "", 1), r"row 275 "),
        (spx_changes, lambda t: t.replace(">CTVA<", ">CTVA<br>WBD<"), "CTVA WBD"),
        (spx_changes, lambda t: t.replace(">CTVA<", ">CTVA, WBD<"), "CTVA, WBD"),
        (spx_changes, lambda t: t.replace(">CTVA<", ">CTVA | WBD<"), "CTVA"),
        (spx_changes, lambda t: t.replace(">CTVA<", "><"), "Corteva"),
        (spx_members, lambda t: t.replace("<td>MMM</td>", "<td></td>"), "row 1 "),
        (spx_members, lambda t: t.replace("<td>MMM</td>", "<td>3M</td>"), "row 1 "),
        (spx_members, lambda t: t.replace("<td>AOS</td>", "<td>MMM</td>"), "MMM twice"),
        (spx_members, lambda t: t.replace("0000066740", "66740x"), "66740x"),
        (spx_members, lambda t: t.replace("1957-03-04", "1957-13-04", 1), "1957-13-04"),
    ],
)
def test_unusable_pages(read: Callable, damage: Callable[[str], str], reason: str):
    name = read.__name__
    html = damage(real(name))
    assert html != real(name)
    with pytest.raises(PageError, match=reason) as exc:
        read(html)
    assert isinstance(exc.value, ValueError)
    title = SPX.members_title if read is spx_members else SPX.changes_title
    assert title in str(exc.value)


# --- small invented tables ------------------------------------------------------------------------

SMALL = replace(NDX, low=2, high=4)
ROW = "<tr>" + "<td>{}</td>" * 6 + "</tr>"
ONE_LINE = (
    "<tr><th>Date</th><th>Added Ticker</th><th>Added Security</th><th>Removed Ticker</th>"
    "<th>Removed Security</th><th>Reason</th></tr>"
)
TWO_LINES = (
    '<tr><th rowspan="2">Date</th><th colspan="2">Added</th><th colspan="2">Removed</th>'
    '<th rowspan="2">Reason</th></tr>'
    "<tr><th>Ticker</th><th>Security</th><th>Ticker</th><th>Security</th></tr>"
)
NDX_ROWS = (
    ROW.format("December 21, 2026", "AAAA", "Alpha", "ZZZZ", "Omega", "Annual changes")
    + ROW.format("May 4, 2026", "BBBB", "Beta", "", "", "Spin-off")
    + ROW.format("May 11, 2026", "", "", "CCCC", "Gamma", "Acquired")
)
NDX_CHANGES = (
    Change(date(2026, 5, 4), "add", "BBBB", "Beta"),
    Change(date(2026, 5, 11), "remove", "CCCC", "Gamma"),
    Change(date(2026, 12, 21), "add", "AAAA", "Alpha"),
    Change(date(2026, 12, 21), "remove", "ZZZZ", "Omega"),
)


def small_changes(rows: str, head: str = ONE_LINE, table: str = '<table id="changes">'):
    return parse_changes(page(f"{table}{head}{rows}</table>", NDX.changes_title), SMALL)


def small_members(rows: str, head: str | None = None, table: str = '<table id="constituents">'):
    head = head or (
        "<tr><th>Ticker</th><th>Company</th><th>ISIN</th><th>ICB Industry</th>"
        "<th>ICB Subsector</th></tr>"
    )
    return parse_members(page(f"{table}{head}{rows}</table>", NDX.members_title), SMALL)


def member(symbol: str, name: str = "Some Company") -> str:
    return f"<tr><td>{symbol}</td><td>{name}</td><td>US0000000000</td><td>X</td><td>Y</td></tr>"


@pytest.mark.parametrize("head", [ONE_LINE, TWO_LINES])
def test_ndx_changes_shape(head):
    assert small_changes(NDX_ROWS, head) == NDX_CHANGES


def test_ndx_members_shape():
    row = member("BB.B", "Beta").replace("<td>BB.B</td>", '<th scope="row">BB.B</th>')
    got = small_members(member("AAAA", "Alpha &amp; Co.") + row)
    assert got == (Listed("AAAA", "Alpha & Co.", None, None), Listed("BB.B", "Beta", None, None))


@pytest.mark.parametrize("n", [1, 5])
def test_ndx_bounds_count_symbols(n):
    with pytest.raises(PageError, match=f"{n} symbols, expected 2 to 4"):
        small_members("".join(member(s) for s in ("AA", "BB", "CC", "DD", "EE")[:n]))


def test_a_company_with_two_share_classes_counts_once():
    head = "<tr><th>Symbol</th><th>Security</th><th>CIK</th></tr>"
    rows = "".join(
        f"<tr><td>{s}</td><td>{s}</td><td>{c}</td></tr>"
        for s, c in (("AA.A", "11"), ("AA.B", "11"), ("BB", "22"), ("CC", ""), ("DD", ""))
    )
    html = f'<table id="constituents">{head}{rows}</table>'
    rule = replace(SPX, low=4, high=4)
    got = parse_members(page(html, SPX.members_title), rule)
    assert [m.cik for m in got] == ["0000000011", "0000000011", "0000000022", None, None]
    with pytest.raises(PageError, match="4 companies, expected 5 to 6"):
        parse_members(page(html, SPX.members_title), replace(rule, low=5, high=6))


def test_table_found_by_its_headers_without_an_id():
    navbox = '<table class="navbox"><tr><th>Ticker</th><td>AAAA</td></tr></table>'
    html = f"{navbox}<table>{ONE_LINE}{NDX_ROWS}</table>{navbox}"
    assert parse_changes(page(html, NDX.changes_title), SMALL) == NDX_CHANGES
    with pytest.raises(PageError, match="2 tables"):
        parse_changes(page(html + f"<table>{ONE_LINE}{NDX_ROWS}</table>", NDX.changes_title), SMALL)


def test_a_header_name_twice_is_an_error():
    with pytest.raises(PageError, match="column 'added ticker'"):
        small_changes(NDX_ROWS, ONE_LINE.replace("Removed Ticker", "Added Ticker"))


def test_notes_styles_and_nested_tables_are_dropped():
    rows = (
        "<tr><td><span data-sort-value='x'>May 4,&nbsp;2026</span><sup>[1]</sup></td>"
        "<td><style>.a{color:red}</style><a href='#'>BBBB</a><sup><a>[a]</a></sup>\n</td>"
        "<td>Beta<table><tr><td>AAAA</td></tr></table></td><td></td><td></td><td></td></tr>"
    )
    assert small_changes(rows) == (Change(date(2026, 5, 4), "add", "BBBB", "Beta"),)


def test_a_note_left_open_does_not_empty_the_next_cells():
    rows = NDX_ROWS.replace("<td>AAAA</td>", "<td>AAAA<sup>[1]</td>")
    assert small_changes(rows) == NDX_CHANGES


def test_two_paragraphs_in_a_ticker_cell_are_two_symbols():
    for cell in ("<p>AA</p><p>BB</p>", "<ul><li>AA</li><li>BB</li></ul>", "<div>AA</div>BB"):
        with pytest.raises(PageError, match="AA BB"):
            small_changes(ROW.format("May 4, 2026", cell, "Beta", "", "", ""))


def test_a_date_over_several_rows():
    rows = (
        '<tr><td rowspan="2">May 4, 2026</td><td>AAAA</td><td>Alpha</td>'
        '<td rowspan="2">ZZZZ</td><td rowspan="2">Omega</td><td>x</td></tr>'
        "<tr><td>BBBB</td><td>Beta</td><td>y</td></tr>"
        "<tr></tr>" + ROW.format("May 11, 2026", "", "", "CCCC", "Gamma", "z")
    )
    assert small_changes(rows) == (
        Change(date(2026, 5, 4), "add", "AAAA", "Alpha"),
        Change(date(2026, 5, 4), "add", "BBBB", "Beta"),
        Change(date(2026, 5, 4), "remove", "ZZZZ", "Omega"),  # one exit, shown once for two rows
        Change(date(2026, 5, 11), "remove", "CCCC", "Gamma"),
    )


@pytest.mark.parametrize("day", ["2026-05-04", "May 4, 2026", "4 May 2026", "May  4, 2026"])
def test_date_spellings(day):
    assert small_changes(ROW.format(day, "BBBB", "Beta", "", "", ""))[0].effective == date(
        2026, 5, 4
    )


@pytest.mark.parametrize(
    "row",
    [
        ROW.format("May 4, 2026", "", "", "", "", "Renamed"),  # dated, no change to read
        ROW.format("May 4, 2026", "AAAA", "Alpha", "", "Omega", ""),  # an exit without its ticker
        ROW.format("May 4, 2026", "NaN", "", "", "", ""),
        ROW.format("May 4, 2026", "n/a", "", "", "", ""),
        ROW.format("May 4, 2026", "AA-B", "Alpha", "", "", ""),  # not Wikipedia's AA.B
        ROW.format("May 4, 2026", "AAAA *", "Alpha", "", "", ""),
        "<tr><td>May 4, 2026</td><td>AAAA</td></tr>",  # cut short
        '<tr><td colspan="6">2026</td></tr>',
    ],
)
def test_a_row_that_cannot_be_read_is_named(row):
    with pytest.raises(PageError, match="row 4 "):
        small_changes(NDX_ROWS + row)


def test_absurd_spans_do_not_fill_the_memory():
    row = '<tr><td colspan="999999999999">x</td></tr>'
    with pytest.raises(PageError, match="row 4 "):
        small_changes(NDX_ROWS + row)
    with pytest.raises(PageError, match="row 4 "):
        small_changes(NDX_ROWS + '<tr><td rowspan="2;" colspan="-1">x</td></tr>')


def test_a_change_listed_twice_is_returned_twice():
    """The page contradicts itself: the composition step sees it, the parser hides nothing."""
    once = ROW.format("May 4, 2026", "BBBB", "Beta", "", "", "")
    assert Counter(small_changes(once * 2)) == {NDX_CHANGES[0]: 2}


# --- the real Nasdaq-100 tables -------------------------------------------------------------------


def ndx_real(name: str) -> str:
    if not (FIXTURES / f"{name}.html").exists():
        pytest.skip(f"tests/fixtures/wikipedia/{name}.html is not in the repository yet")
    return real(name)


def test_ndx_members():
    members = parse_members(page(ndx_real("ndx_members"), NDX.members_title, 1392578254), NDX)
    assert len(members) == len({m.symbol for m in members}) == 101
    assert {m.cik for m in members} == {m.added for m in members} == {None}
    assert {"AAPL", "MSFT", "NVDA"} <= {m.symbol for m in members}


def test_ndx_changes():
    changes = parse_changes(page(ndx_real("ndx_changes"), NDX.changes_title, 1392473608), NDX)
    assert len(changes) == 431
    assert changes == tuple(sorted(changes))


def test_the_page_of_another_index_is_refused():
    """Both indices' tables have the same ids and headers."""
    with pytest.raises(PageError, match="Nasdaq-100"):
        parse_changes(page(real("spx_changes"), SPX.changes_title), NDX)
    with pytest.raises(PageError, match="NASDAQ-100"):
        parse_members(page(real("spx_members"), SPX.members_title), NDX)
