"""A fake Wikipedia for the tests of the composition step and of the night (chantier 7)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta
from html import escape
from zlib import crc32

import httpx

from market_data.compositions.pages import Change, PageArchive, WikipediaClient

UA = "synthetic-tool/0.1 (someone@example.org)"


def members_html(
    symbols: str, same: Mapping[str, str] | None = None, cik: bool = True, header: str = "Symbol"
) -> str:
    """The list of ``symbols``; ``same`` gives a symbol the CIK of another one."""
    lines = []
    for symbol in symbols.split():
        number = crc32((same or {}).get(symbol, symbol).encode())
        cells = f"<td>{symbol}</td><td>{symbol} Inc.</td>" + (f"<td>{number}</td>" if cik else "")
        lines.append(f"<tr>{cells}</tr>")
    head = f"<tr><th>{header}</th><th>Security</th>{'<th>CIK</th>' if cik else ''}</tr>"
    return f'<table id="constituents">{head}{"".join(lines)}</table>'


def changes_html(changes: Iterable[Change]) -> str:
    """One row a change, below one of 2007: the real pages begin long before any first date."""
    head = (
        '<tr><th rowspan="2">Date</th><th colspan="2">Added</th><th colspan="2">Removed</th></tr>'
        "<tr><th>Ticker</th><th>Security</th><th>Ticker</th><th>Security</th></tr>"
    )
    lines = []
    for c in (*changes, Change(date(2007, 1, 3), "remove", "GONE", "Gone Inc.")):
        side = f"<td>{c.symbol}</td><td>{escape(c.name or c.symbol)}</td>"
        both = (side, "<td></td><td></td>")
        cells = "".join(both if c.kind == "add" else both[::-1])
        lines.append(f"<tr><td>{c.effective.isoformat()}</td>{cells}</tr>")
    return f'<table id="changes">{head}{"".join(lines)}</table>'


class Wikipedia:
    """Answers the pages of ``pages`` (title -> HTML). ``refuse``: title -> the HTTP status, or the
    exception, that answers instead. ``moved``: title -> the title it now redirects to.
    ``requests``: the titles asked, tries included."""

    def __init__(self) -> None:
        self.pages: dict[str, str] = {}
        self.refuse: dict[str, int | Exception] = {}
        self.moved: dict[str, str] = {}
        self.requests: list[str] = []
        self.agents: set[str] = set()

    def handler(self, request: httpx.Request) -> httpx.Response:
        title = request.url.params["page"]
        self.requests.append(title)
        self.agents.add(request.headers["user-agent"])
        refusal = self.refuse.get(title)
        if isinstance(refusal, Exception):
            raise refusal
        if refusal is not None:
            return httpx.Response(refusal)
        final = self.moved.get(title, title)
        answer = {"title": final, "revid": 1000 + len(self.requests), "text": self.pages[title]}
        if final != title:
            answer["redirects"] = [{"from": title, "to": final}]
        return httpx.Response(200, json={"parse": answer})

    def down(self, how: int | Exception | None = 503) -> None:
        """Every page refused; None: back."""
        self.refuse = {} if how is None else dict.fromkeys(self.pages, how)

    def client(self, archive: PageArchive, now) -> WikipediaClient:
        return WikipediaClient(
            UA,
            archive=archive,
            transport=httpx.MockTransport(self.handler),
            sleep=lambda seconds: None,
            now=now,
        )


class Clock:
    """A clock that advances a second each time it is read."""

    def __init__(self, at: datetime) -> None:
        self.at = at

    def __call__(self) -> datetime:
        self.at += timedelta(seconds=1)
        return self.at
