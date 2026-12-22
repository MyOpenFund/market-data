"""The Wikipedia pages the index compositions come from.

Two pages an index (``INDEX_PAGES``): today's members and the dated changes. They are read through
the MediaWiki API, one request at a time, with the operator's own User-Agent
(``MOF_WIKIPEDIA_USER_AGENT``, a tool name and a contact, as Wikimedia's policy asks: required,
never defaulted, never logged, in no message). A refusal is waited out as asked
(``Retry-After``) or reported, never worked around. Every answer is archived as received
(``PageArchive``) before anything reads it, so a composition can be replayed from the archive.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx

from market_data.archive import _publish, _segment

__all__ = [
    "INDEX_PAGES",
    "SOURCE",
    "USER_AGENT_ENV",
    "IndexPages",
    "Page",
    "PageArchive",
    "WikipediaClient",
    "WikipediaError",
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
    """One rendered page: the title asked for, its revision id and when it was read."""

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


class PageArchive:
    """Wikipedia's answers as received: ``<root>/wikipedia/<title, percent-encoded>/<UTC
    time>-<sha256 prefix>.bin`` plus a ``.json`` sidecar (title, status, sha256, fetched_at).
    Files are never rewritten."""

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
        path = directory / f"{fetched_at:%Y%m%dT%H%M%S%fZ}-{digest[:16]}.bin"
        meta = {"title": title, "status": status, "sha256": digest,
                "fetched_at": fetched_at.isoformat()}  # fmt: skip
        _publish(path, body)
        # the sidecar last: an answer without one is a write that did not finish
        _publish(path.with_suffix(".json"), json.dumps(meta, sort_keys=True).encode())
        return path

    def pages(self, title: str) -> list[Page]:
        """The pages read so far, oldest first. Refusals and answers without a page are left out;
        an answer that is no longer what was archived raises ``ValueError``."""
        out = []
        for sidecar in sorted(self._dir(title).glob("*.json")):  # the name starts with the time
            meta = json.loads(sidecar.read_bytes())
            # another title can share the directory where file names ignore case
            if meta["title"] != title or meta["status"] != 200:
                continue
            path = sidecar.with_suffix(".bin")
            body = path.read_bytes() if path.exists() else b""
            if hashlib.sha256(body).hexdigest() != meta["sha256"]:
                raise ValueError(f"archived Wikipedia answer {path} is missing or corrupted")
            try:
                out.append(_page(title, body, datetime.fromisoformat(meta["fetched_at"])))
            except WikipediaError:
                continue
        return out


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
        params = {"action": "parse", "page": title, "prop": "text|revid", "format": "json",
                  "formatversion": "2"}  # fmt: skip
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
