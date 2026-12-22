"""The Wikipedia pages the index compositions come from.

Two pages an index (``INDEX_PAGES``): today's members and the dated changes. They are read through
the MediaWiki API, one request at a time, with the operator's own User-Agent
(``MOF_WIKIPEDIA_USER_AGENT``, a tool name and a contact, as Wikimedia's policy asks: required,
never defaulted, never logged, in no message). A refusal is waited out as asked
(``Retry-After``) or reported, never worked around. Every answer is archived as received
(``PageArchive``) before anything reads it, so a composition can be replayed from the archive.

``parse_members`` and ``parse_changes`` read the tables of a page: found by their id, else by
their headers, and each cell by its column's header. What cannot be read is a ``PageError`` naming
the page, the reason and the row: a row is never skipped, and a page is read whole or not at all.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from pathlib import Path

import httpx

from market_data.archive import _publish, _segment

__all__ = [
    "INDEX_PAGES",
    "SOURCE",
    "USER_AGENT_ENV",
    "Change",
    "IndexPages",
    "Listed",
    "Page",
    "PageArchive",
    "PageError",
    "WikipediaClient",
    "WikipediaError",
    "parse_changes",
    "parse_members",
    "user_agent_from_env",
]

SOURCE = "wikipedia"
USER_AGENT_ENV = "MOF_WIKIPEDIA_USER_AGENT"
API_URL = "https://en.wikipedia.org/w/api.php"
TIMEOUT_S = 60.0
MAX_TRIES = 3
# Wait before the second try when the server names none; doubled before the third.
BACKOFF_S = 5.0
# A longer Retry-After is not waited out: the page is not available for this run.
MAX_WAIT_S = 120.0
_DAY_S = 86_400.0
_STAMP = "%Y%m%dT%H%M%S%fZ"  # an archived answer's name starts with its UTC time


@dataclass(frozen=True)
class IndexPages:
    """Where an index is read, and the size its member list may have (bounds included): distinct
    CIKs plus the symbols without one when the list has a CIK column, symbols otherwise."""

    index_code: str
    members_title: str
    changes_title: str
    low: int
    high: int
    has_cik: bool


INDEX_PAGES: dict[str, IndexPages] = {
    rule.index_code: rule
    for rule in (
        IndexPages(
            index_code="SPX",
            members_title="List of S&P 500 companies",
            changes_title="Historical components of the S&P 500",
            low=495,
            high=505,
            has_cik=True,
        ),
        # The page "Nasdaq-100" itself lists no member any more (2026-12-22).
        IndexPages(
            index_code="NDX",
            members_title="List of NASDAQ-100 companies",
            changes_title="Historical components of the Nasdaq-100",
            low=97,
            high=106,
            has_cik=False,
        ),
    )
}


@dataclass(frozen=True)
class Page:
    """One rendered page: the title asked for (moved since or not), its revision id and when it was
    read."""

    title: str
    revision: int
    fetched_at: datetime
    html: str


class WikipediaError(RuntimeError):
    """A page not available for this run. The message holds the page title and the reason only."""

    def __init__(self, title: str, reason: str) -> None:
        super().__init__(f"Wikipedia page {title!r}: {reason}")


def _checked_user_agent(value: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError(
            f"{USER_AGENT_ENV} is not set: Wikimedia asks for a User-Agent with a tool name and a "
            "contact"
        )
    if not (value.isascii() and value.isprintable()):  # else httpx quotes the value in its error
        raise ValueError(f"{USER_AGENT_ENV} must be printable ASCII on one line")
    return value


def user_agent_from_env(env: Mapping[str, str] | None = None) -> str:
    """The Wikipedia User-Agent from ``MOF_WIKIPEDIA_USER_AGENT`` (a tool name and a contact)."""
    return _checked_user_agent((os.environ if env is None else env).get(USER_AGENT_ENV) or "")


def _page(title: str, body: bytes, fetched_at: datetime) -> Page:
    """The page of an HTTP 200 answer; ``WikipediaError`` when the answer holds none."""
    try:
        answer = json.loads(body)
    except ValueError:
        raise WikipediaError(title, "the answer is not JSON") from None
    error = answer.get("error") if isinstance(answer, dict) else None
    if error is not None:
        code = error.get("code") if isinstance(error, dict) else None
        raise WikipediaError(title, f"the API answered the error {str(code)[:80]!r}")
    parsed = answer.get("parse") if isinstance(answer, dict) else None
    if not isinstance(parsed, dict):
        raise WikipediaError(title, "the answer holds no page")
    revision, html = parsed.get("revid"), parsed.get("text")
    if not isinstance(revision, int) or revision <= 0:
        raise WikipediaError(title, "the answer has no revision id")
    if not isinstance(html, str) or not html.strip():
        raise WikipediaError(title, "the answer has no text")
    return Page(title=title, revision=revision, fetched_at=fetched_at, html=html)


def _final_title(body: bytes) -> str | None:
    """The title of the page an answer holds: not the one asked for when that one was moved."""
    try:
        title = json.loads(body)["parse"]["title"]
    except (ValueError, LookupError, TypeError):
        return None
    return title if isinstance(title, str) else None


def _time_of(name: str) -> datetime | None:
    """The time an archived file's name starts with; None for a file that is not ours."""
    try:
        return datetime.strptime(name.partition("-")[0], _STAMP).replace(tzinfo=UTC)
    except ValueError:
        return None


class PageArchive:
    """Wikipedia's answers as received: ``<root>/wikipedia/<title asked, percent-encoded>/<UTC
    time>-<sha256 prefix>.bin`` plus a ``.json`` sidecar (title, final_title, status, sha256,
    fetched_at). ``final_title`` is the title of the page answered: another one once the page asked
    for was moved. Files are never rewritten."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def _dir(self, title: str) -> Path:
        return self.root / SOURCE / _segment(title)

    def put(self, title: str, status: int, body: bytes, fetched_at: datetime) -> Path:
        if fetched_at.tzinfo is None:
            raise ValueError("fetched_at needs a time zone")
        fetched_at = fetched_at.astimezone(UTC)
        digest = hashlib.sha256(body).hexdigest()
        directory = self._dir(title)
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"{fetched_at.strftime(_STAMP)}-{digest[:16]}.bin"
        meta = {"title": title, "final_title": _final_title(body), "status": status,
                "sha256": digest, "fetched_at": fetched_at.isoformat()}  # fmt: skip
        _publish(path, body)
        # the sidecar last: an answer without one is a write that did not finish
        _publish(path.with_suffix(".json"), json.dumps(meta, sort_keys=True).encode())
        return path

    def pages(self, title: str) -> list[Page]:
        """The pages read so far, oldest first. Refusals and answers without a page are left out;
        an answer that is no longer what was archived raises ``ValueError``."""
        return list(self.read(title))

    def read(
        self,
        title: str,
        *,
        newest_first: bool = False,
        damaged: Callable[[str], object] | None = None,
    ) -> Iterator[Page]:
        """``pages``, each read from the disk when it is asked for: a night needs the last few of
        an archive that grows by one page of 0.3 to 0.65 MB a night. ``damaged``: told of each
        answer that cannot be read any more, which is then left out instead of raising."""
        sidecars = [path for path in self._dir(title).glob("*.json") if _time_of(path.name)]
        for sidecar in sorted(sidecars, reverse=newest_first):  # the name starts with the time
            try:
                page = self._archived(title, sidecar)
            except ValueError as exc:
                if damaged is None:
                    raise
                damaged(str(exc))
                continue
            if page is not None:
                yield page

    def _archived(self, title: str, sidecar: Path) -> Page | None:
        """One archived answer: None when it holds no page of ``title``, ``ValueError`` when it is
        no longer what was archived."""
        wrong = f"archived Wikipedia answer {sidecar.stem} of {title!r} is missing or corrupted"
        try:
            meta = json.loads(sidecar.read_bytes())
            # another title can share the directory where file names ignore case
            if meta["title"] != title or meta["status"] != 200:
                return None
            digest, fetched_at = meta["sha256"], datetime.fromisoformat(meta["fetched_at"])
            body = sidecar.with_suffix(".bin").read_bytes()
        except (OSError, ValueError, LookupError, TypeError) as exc:
            raise ValueError(f"{wrong} ({type(exc).__name__})") from None
        if hashlib.sha256(body).hexdigest() != digest:
            raise ValueError(wrong)
        try:
            return _page(title, body, fetched_at)
        except WikipediaError:
            return None

    def last_answer(self, title: str) -> datetime | None:
        """The time of the newest answer, whatever its status; None before the first one. An
        answer whose sidecar was never written counts: a run was there."""
        times = (_time_of(path.name) for path in self._dir(title).glob("*.bin"))
        return max(filter(None, times), default=None)


class WikipediaClient:
    """Reads one page per call, archiving every answer.

    HTTP 429, a server error (5xx) and a transport failure are tried ``MAX_TRIES`` times in all,
    after the ``Retry-After`` the server sent, else ``BACKOFF_S`` doubled each time. A wait above
    ``MAX_WAIT_S`` and any other refusal are a ``WikipediaError`` at once. A wait still running
    when a page is given up holds for the next page asked of the same client."""

    def __init__(
        self,
        user_agent: str,
        *,
        archive: PageArchive,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.archive = archive
        self._sleep, self._now = sleep, now
        self._closed_until: datetime | None = None
        self._http = httpx.Client(
            transport=transport,
            timeout=TIMEOUT_S,
            headers={"User-Agent": _checked_user_agent(user_agent)},
        )

    def close(self) -> None:
        self._http.close()

    def _wait_out(self, title: str) -> None:
        """The rest of the wait the server asked for on an earlier page."""
        if self._closed_until is None:
            return
        left = (self._closed_until - self._now()).total_seconds()
        if left > MAX_WAIT_S:
            raise WikipediaError(title, f"not asked, the server wants a wait of {left:.0f} s")
        if left > 0:
            self._sleep(left)
        self._closed_until = None

    def fetch(self, title: str) -> Page:
        """The page ``title`` as rendered now; ``WikipediaError`` when it is not available."""
        self._wait_out(title)
        # ``redirects``: a page that was moved is followed to its new title
        params = {"action": "parse", "page": title, "redirects": "1", "prop": "text|revid",
                  "format": "json", "formatversion": "2"}  # fmt: skip
        for attempt in range(MAX_TRIES):
            asked = None
            try:
                response = self._http.get(API_URL, params=params)
            except httpx.HTTPError as exc:
                reason = f"the request failed ({type(exc).__name__})"
            else:
                status, fetched_at = response.status_code, self._now().astimezone(UTC)
                self.archive.put(title, status, response.content, fetched_at)
                if status == 200:
                    return _page(title, response.content, fetched_at)
                reason = f"HTTP {status}"
                if status != 429 and status < 500:
                    break
                asked = _retry_after(response, fetched_at)
            last = attempt == MAX_TRIES - 1
            if asked is not None and (last or asked > MAX_WAIT_S):
                # a day is longer than any run, and a date the clock can hold
                self._closed_until = fetched_at + timedelta(seconds=min(asked, _DAY_S))
                reason += f", the server wants a wait of {asked:g} s"
                break
            if last:
                reason += f", {MAX_TRIES} tries"
                break
            self._sleep(BACKOFF_S * 2**attempt if asked is None else asked)
        # outside the except block: a transport exception holds the request, hence the User-Agent
        raise WikipediaError(title, reason)


def _retry_after(response: httpx.Response, now: datetime) -> float | None:
    """Seconds to wait from ``Retry-After`` (a number or an HTTP date); None when it says none."""
    raw = response.headers.get("Retry-After", "").strip()
    try:
        value = float(raw)
    except ValueError:
        try:
            until = parsedate_to_datetime(raw)
        except (ValueError, OverflowError):
            return None
        if until.tzinfo is None:  # "-0000"
            until = until.replace(tzinfo=UTC)
        value = (until - now).total_seconds()
    return value if value > 0 and math.isfinite(value) else None


# --- the tables -----------------------------------------------------------------------------------

MEMBERS_TABLE, CHANGES_TABLE = "constituents", "changes"
# column -> its header on the pages, lower case, a two-line header joined ("added ticker")
_MEMBER_COLUMNS = {"symbol": ("symbol", "ticker"), "name": ("security", "company")}
_CIK_COLUMN = {"cik": ("cik",)}
_ADDED_COLUMN = {"added": ("date added",)}
_CHANGE_COLUMNS = {
    "date": ("effective date", "date"),
    "added ticker": ("added ticker",),
    "added security": ("added security",),
    "removed ticker": ("removed ticker",),
    "removed security": ("removed security",),
}
# Wikipedia's spelling of a US ticker, share class after a dot (BRK.B)
_SYMBOL = re.compile(r"[A-Z]{1,5}(\.[A-Z]{1,2})?")
_CIK = re.compile(r"[0-9]{1,10}")
_DATE_FORMATS = ("%B %d, %Y", "%Y-%m-%d", "%b %d, %Y", "%d %B %Y")
_DROPPED_TAGS = frozenset({"sup", "style", "script"})  # notes and styles are not cell text
_BREAK_TAGS = frozenset({"br", "p", "div", "li", "ul", "ol", "hr", "dl", "dt", "dd"})
_MAX_SPAN = 1000  # the HTML standard's own limit for colspan


@dataclass(frozen=True)
class Listed:
    """A current member as listed. ``cik`` has 10 digits, ``added`` is the page's own date; each
    is None where the page has no such column or an empty cell."""

    symbol: str
    name: str
    cik: str | None
    added: date | None


@dataclass(frozen=True, order=True)
class Change:
    """One entry (``kind`` ``"add"``) or exit (``"remove"``), with the ticker of the time."""

    effective: date
    kind: str
    symbol: str
    name: str = ""


class PageError(ValueError):
    """A page that cannot be used for this run: names the page, the reason, and the row when one
    cannot be read."""

    def __init__(self, page: Page, reason: str) -> None:
        super().__init__(f"Wikipedia page {page.title!r} (revision {page.revision}): {reason}")


@dataclass(eq=False)
class _Cell:
    header: bool
    colspan: int
    rowspan: int
    parts: list[str] = field(default_factory=list)
    dropping: int = 0  # open tags whose text is dropped

    @property
    def text(self) -> str:
        return " ".join("".join(self.parts).split())


@dataclass(eq=False)
class _Table:
    id: str | None
    rows: list[list[_Cell]] = field(default_factory=list)
    cell: _Cell | None = None  # the open cell


def _span(value: str | None) -> int:
    value = (value or "").strip()
    return min(max(int(value[:9]), 1), _MAX_SPAN) if value.isdecimal() else 1


class _Tables(HTMLParser):
    """Every table of a page, nested ones apart from the cell that holds them."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: list[_Table] = []
        self._open: list[_Table] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "table":
            self._open.append(_Table(dict(attrs).get("id")))
            self.tables.append(self._open[-1])
            return
        if not self._open:
            return
        table = self._open[-1]
        if tag == "tr":
            table.rows.append([])
            table.cell = None
        elif tag in ("td", "th"):
            if not table.rows:
                table.rows.append([])
            spans = dict(attrs)
            table.cell = _Cell(
                tag == "th", _span(spans.get("colspan")), _span(spans.get("rowspan"))
            )
            table.rows[-1].append(table.cell)
        elif table.cell is not None:
            if tag in _DROPPED_TAGS:
                table.cell.dropping += 1
            elif tag in _BREAK_TAGS:
                table.cell.parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        if not self._open:
            return
        table = self._open[-1]
        if tag == "table":
            self._open.pop()
        elif tag in ("td", "th", "tr"):
            table.cell = None
        elif table.cell is not None:
            if tag in _DROPPED_TAGS:
                table.cell.dropping = max(0, table.cell.dropping - 1)
            elif tag in _BREAK_TAGS:
                table.cell.parts.append(" ")

    def handle_data(self, data: str) -> None:
        cell = self._open[-1].cell if self._open else None
        if cell is not None and not cell.dropping:
            cell.parts.append(data)


def _grid(table: _Table) -> list[dict[int, _Cell]]:
    """Column -> cell for every row that has cells of its own, spans expanded: a cell over
    several columns or rows is the same object in each."""
    grid: list[dict[int, _Cell]] = []
    running: dict[int, tuple[_Cell, int]] = {}  # column -> cell from above, rows it still covers
    for cells in table.rows:
        line = {column: cell for column, (cell, _) in running.items()}
        running = {c: (cell, left - 1) for c, (cell, left) in running.items() if left > 1}
        column = 0
        for cell in cells:
            while column in line:
                column += 1
            for _ in range(cell.colspan):
                line[column] = cell
                if cell.rowspan > 1:
                    running[column] = (cell, cell.rowspan - 1)
                column += 1
        if cells:
            grid.append(line)
    return grid


@dataclass(eq=False)
class _Read:
    """A table read: its headers by column, then its data rows."""

    headers: dict[int, str]
    rows: list[dict[int, _Cell]]

    @classmethod
    def of(cls, table: _Table) -> _Read:
        grid = _grid(table)
        n = 0
        while n < len(grid) and all(cell.header for cell in grid[n].values()):
            n += 1
        headers = {}
        for column in sorted({c for line in grid[:n] for c in line}):
            # a cell over both header lines counts once
            cells = dict.fromkeys(line[column] for line in grid[:n] if column in line)
            headers[column] = " ".join(cell.text for cell in cells).casefold()
        return cls(headers, grid[n:])

    def columns(self, wanted: Mapping[str, tuple[str, ...]]) -> tuple[dict[str, int], list[str]]:
        """Where each wanted column is, and what is wrong with the others."""
        found, wrong = {}, []
        for name, headers in wanted.items():
            at = [column for column, header in self.headers.items() if header in headers]
            if len(at) == 1:
                found[name] = at[0]
            else:
                wrong.append(f"{'no' if not at else len(at)} column {name!r}")
        return found, wrong


def _read_table(
    page: Page, table_id: str, wanted: Mapping[str, tuple[str, ...]]
) -> tuple[_Read, dict[str, int]]:
    """The page's table ``table_id``, else its only table with every wanted column."""
    parser = _Tables()
    parser.feed(page.html)
    parser.close()
    fits = [_Read.of(table) for table in parser.tables if table.id == table_id]
    if not fits:
        reads = [_Read.of(table) for table in parser.tables]
        fits = [read for read in reads if not read.columns(wanted)[1]]
    if len(fits) != 1:
        many = f"{len(fits)} tables" if fits else "no table"
        raise PageError(page, f"{many} {table_id!r}, by id or by columns ({', '.join(wanted)})")
    columns, wrong = fits[0].columns(wanted)
    if wrong:
        headers = ", ".join(repr(header) for header in fits[0].headers.values())
        raise PageError(page, f"table {table_id!r} has {', '.join(wrong)} (headers: {headers})")
    return fits[0], columns


class _Row:
    """One data row, its cells by column name; every complaint names the row."""

    def __init__(
        self, page: Page, number: int, line: dict[int, _Cell], columns: Mapping[str, int]
    ) -> None:
        self._page, self._number, self._line = page, number, line
        absent = [name for name, column in columns.items() if column not in line]
        if absent:
            raise self.error(f"no cell for {', '.join(absent)}")
        self.cells = {name: line[column] for name, column in columns.items()}

    def error(self, reason: str) -> PageError:
        text = " | ".join(cell.text for _, cell in sorted(self._line.items()))
        return PageError(self._page, f"row {self._number} ({text[:160]}): {reason}")

    def text(self, name: str) -> str:
        return self.cells[name].text

    def symbol(self, name: str) -> str:
        """The symbol of a cell, empty when the cell is. A lone "|" is table markup the page
        shows by mistake ("ITT |", 2011)."""
        text = self.text(name)
        symbol = " ".join(word for word in text.split() if word != "|")
        if symbol and not _SYMBOL.fullmatch(symbol):
            raise self.error(f"{text!r} is not one symbol")
        return symbol

    def day(self, name: str) -> date | None:
        """The date of a cell, None when the cell is empty."""
        text = self.text(name)
        if not text:
            return None
        for form in _DATE_FORMATS:
            try:
                return datetime.strptime(text, form).date()
            except ValueError:
                continue
        raise self.error(f"{text!r} is not a date")


def _check_title(page: Page, title: str) -> None:
    # the tables of both indices carry the same ids: another index's page would read as well
    if page.title != title:
        raise PageError(page, f"is not the page asked for, {title!r}")


def parse_members(page: Page, rule: IndexPages) -> tuple[Listed, ...]:
    """The current members in the page's order. The number of companies (of symbols without a CIK
    column) must be within the rule's bounds, and no symbol be there twice."""
    _check_title(page, rule.members_title)
    wanted = _MEMBER_COLUMNS | (_CIK_COLUMN if rule.has_cik else {})
    table, columns = _read_table(page, MEMBERS_TABLE, wanted)
    columns |= table.columns(_ADDED_COLUMN)[0]
    members: dict[str, Listed] = {}
    for number, line in enumerate(table.rows, 1):
        row = _Row(page, number, line, columns)
        symbol = row.symbol("symbol")
        if not symbol:
            raise row.error("no symbol")
        if symbol in members:
            raise row.error(f"{symbol} twice")
        cik = row.text("cik") if rule.has_cik else ""
        if cik and not _CIK.fullmatch(cik):
            raise row.error(f"{cik!r} is not a CIK")
        members[symbol] = Listed(
            symbol=symbol,
            name=row.text("name"),
            cik=cik.zfill(10) if cik else None,
            added=row.day("added") if "added" in columns else None,
        )
    count = len({m.cik or m.symbol for m in members.values()})
    if not rule.low <= count <= rule.high:
        unit = "companies" if rule.has_cik else "symbols"
        raise PageError(page, f"{count} {unit}, expected {rule.low} to {rule.high}")
    return tuple(members.values())


def parse_changes(page: Page, rule: IndexPages) -> tuple[Change, ...]:
    """The dated changes, by date, then kind, then symbol; those of the coming days included. A
    change the page lists in two rows is returned twice."""
    _check_title(page, rule.changes_title)
    table, columns = _read_table(page, CHANGES_TABLE, _CHANGE_COLUMNS)
    changes: list[Change] = []
    above: dict[int, _Cell] = {}
    for number, line in enumerate(table.rows, 1):
        row = _Row(page, number, line, columns)
        effective = row.day("date")
        if effective is None:
            raise row.error("no date")
        empty = True
        for kind, side in (("add", "added"), ("remove", "removed")):
            symbol, name = row.symbol(f"{side} ticker"), row.text(f"{side} security")
            if not symbol:
                if name:
                    raise row.error(f"{name!r} has no ticker")
                continue
            empty = False
            column = columns[f"{side} ticker"]
            if line[column] is not above.get(column):  # one cell over several rows is one change
                changes.append(Change(effective, kind, symbol, name))
        if empty:
            raise row.error("no change in it")
        above = line
    if not changes:
        raise PageError(page, "no dated row")
    return tuple(sorted(changes))
