"""``market-data`` for the test of the README's quick start: the real command, with Wikipedia's
recorded pages and an invented Massive behind it. No test: run by ``test_end_to_end.py`` as the
``market-data`` of a shell.

Massive lists every member of the recorded pages, and one company more that took the ticker of a
member long gone; each has one price a session."""

import os
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from zlib import crc32

import httpx
from wikipedia_pages import Wikipedia, changes_html

from market_data import cli
from market_data.adapters.massive import MassiveAdapter
from market_data.compositions.pages import INDEX_PAGES, Page, parse_changes, parse_members

FIXTURES = Path(__file__).parent / "fixtures" / "wikipedia"
SPX, NDX = INDEX_PAGES["SPX"], INDEX_PAGES["NDX"]
# The recorded list was still late on the changes of 21 December 2026: with them, it stays true
# whatever the day the test runs. The Nasdaq-100 page of changes is not recorded.
LATE = {">ARE<": ">LNG<", ">MOS<": ">ROIV<"}


def recorded(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def pages() -> dict[str, str]:
    members = recorded("spx_members.html")
    for old, new in LATE.items():
        assert members.count(old) == 1
        members = members.replace(old, new)
    return {
        SPX.members_title: members,
        SPX.changes_title: recorded("spx_changes.html"),
        NDX.members_title: recorded("ndx_members.html"),
        NDX.changes_title: changes_html([]),
    }


def tickers() -> list[str]:
    now, found = datetime.now(UTC), {"FB"}  # FB: another company's today
    for rule, parse in ((SPX, parse_members), (NDX, parse_members)):
        page = Page(rule.members_title, 1, now, pages()[rule.members_title])
        found |= {member.symbol for member in parse(page, rule)}
    assert parse_changes(Page(SPX.changes_title, 1, now, pages()[SPX.changes_title]), SPX)
    return sorted(found)


def massive(request: httpx.Request) -> httpx.Response:
    assert request.headers["authorization"] == "Bearer your-key"
    path = request.url.path
    if "/aggs/grouped/" in path:
        day = date.fromisoformat(path.rsplit("/", 1)[1])
        stamp = int(datetime(day.year, day.month, day.day, 21, tzinfo=UTC).timestamp() * 1000)
        price = {"o": 100, "h": 100, "l": 100, "c": 100, "v": 1000, "t": stamp}
        rows = [{"T": ticker} | price for ticker in tickers()]
        body = {"adjusted": False, "resultsCount": len(rows), "results": rows}
        return httpx.Response(200, json={"status": "OK"} | body)
    if path.endswith("/reference/tickers"):
        active = request.url.params["active"] == "true"
        rows = [
            {
                "ticker": ticker,
                "market": "stocks",
                "active": True,
                "composite_figi": f"BBG{crc32(ticker.encode()):09d}"[:12],
            }
            for ticker in (tickers() if active else ())
        ]
        return httpx.Response(200, json={"status": "OK", "results": rows})
    return httpx.Response(404, json={"status": "NOT_FOUND"})


def main() -> int:
    wiki = Wikipedia()
    wiki.pages = pages()

    def wikipedia(archive):
        client = wiki.client(archive, lambda: datetime.now(UTC))
        assert os.environ["MOF_WIKIPEDIA_USER_AGENT"] == "my-market-store/1.0 (jane@example.org)"
        return client

    cli.make_wikipedia = wikipedia
    cli.make_adapter = lambda source: MassiveAdapter(
        os.environ["MASSIVE_API_KEY"],
        transport=httpx.MockTransport(massive),
        sleep=lambda seconds: None,
        max_history_days=None,  # the README's session gets older
    )
    return cli.main(sys.argv[1:])


if __name__ == "__main__":
    raise SystemExit(main())
