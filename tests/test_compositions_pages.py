"""Fetch and archive of the Wikipedia pages (chantier 7, task 1). Fake transports only."""

import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from market_data.compositions.pages import (
    INDEX_PAGES,
    SOURCE,
    USER_AGENT_ENV,
    IndexPages,
    Page,
    PageArchive,
    WikipediaClient,
    WikipediaError,
    user_agent_from_env,
)

UA = "synthetic-tool/0.1 (someone@example.org)"
TITLE = "Historical components of the S&P 500"
NOW = datetime(2026, 12, 22, 3, 30, tzinfo=UTC)
HTML = '<div class="mw-parser-output"><p>hello</p></div>'


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def refuse(self, request):  # pragma: no cover - only reached by a bug
        raise AssertionError(f"real network call attempted: {request.url.host}")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", refuse)


def answer(html=HTML, revision=1391748949, title=TITLE):
    return {"parse": {"title": title, "pageid": 1, "revid": revision, "text": html}}


class Wiki:
    """A fake Wikipedia: answers from a queue; an exception in the queue is raised."""

    def __init__(self, *answers) -> None:
        self.answers = list(answers)
        self.requests: list[httpx.Request] = []

    def __call__(self, request):
        self.requests.append(request)
        got = self.answers.pop(0)
        if isinstance(got, Exception):
            raise got
        return got


class Clock:
    """Time moves only when the client sleeps."""

    def __init__(self) -> None:
        self.time = NOW
        self.slept: list[float] = []

    def now(self) -> datetime:
        return self.time

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.time += timedelta(seconds=seconds)


def client(tmp_path, wiki, clock=None) -> WikipediaClient:
    clock = clock or Clock()
    return WikipediaClient(
        UA,
        archive=PageArchive(tmp_path),
        transport=httpx.MockTransport(wiki),
        sleep=clock.sleep,
        now=clock.now,
    )


def refusal(status=429, retry_after=None):
    headers = {} if retry_after is None else {"Retry-After": retry_after}
    return httpx.Response(status, headers=headers, text="too many requests, secret page")


def test_index_pages():
    assert SOURCE == "wikipedia"
    assert INDEX_PAGES == {
        "SPX": IndexPages(
            index_code="SPX",
            members_title="List of S&P 500 companies",
            changes_title="Historical components of the S&P 500",
            low=495,
            high=505,
            has_cik=True,
        ),
        "NDX": IndexPages(
            index_code="NDX",
            members_title="List of NASDAQ-100 companies",
            changes_title="Historical components of the Nasdaq-100",
            low=97,
            high=106,
            has_cik=False,
        ),
    }


def test_request_shape(tmp_path):
    wiki = Wiki(httpx.Response(200, json=answer()))
    page = client(tmp_path, wiki).fetch(TITLE)
    (request,) = wiki.requests
    assert request.method == "GET"
    assert (request.url.scheme, request.url.host) == ("https", "en.wikipedia.org")
    assert request.url.path == "/w/api.php"
    assert dict(request.url.params) == {
        "action": "parse",
        "page": TITLE,
        "redirects": "1",
        "prop": "text|revid",
        "format": "json",
        "formatversion": "2",
    }
    assert request.headers["User-Agent"] == UA
    assert page == Page(title=TITLE, revision=1391748949, fetched_at=NOW, html=HTML)


def test_a_moved_page_is_followed(tmp_path):
    """The answer of the API with ``redirects``: the page kept under the title asked for, the
    sidecar says which one it is now."""
    target = "S&P 500 component changes"
    body = answer(title=target)
    body["parse"]["redirects"] = [{"from": TITLE, "to": target}]
    page = client(tmp_path, Wiki(httpx.Response(200, json=body))).fetch(TITLE)
    assert (page.title, page.revision) == (TITLE, 1391748949)
    archive = PageArchive(tmp_path)
    assert archive.pages(TITLE) == [page] and archive.pages(target) == []
    (sidecar,) = tmp_path.rglob("*.json")
    meta = json.loads(sidecar.read_text())
    assert (meta["title"], meta["final_title"]) == (TITLE, target)


@pytest.mark.parametrize("body", [b"", b"[]", b'{"parse": 3}', b'{"parse": {"title": 7}}'])
def test_an_answer_without_a_title_is_archived_as_well(tmp_path, body):
    path = PageArchive(tmp_path).put(TITLE, 200, body, NOW)
    assert json.loads(path.with_suffix(".json").read_text())["final_title"] is None


def test_retry_after_is_obeyed(tmp_path):
    wiki, clock = Wiki(refusal(retry_after="41"), httpx.Response(200, json=answer())), Clock()
    page = client(tmp_path, wiki, clock).fetch(TITLE)
    assert clock.slept == [41.0]
    assert len(wiki.requests) == 2
    assert page.fetched_at == NOW + timedelta(seconds=41)


def test_retry_after_as_a_date_is_obeyed(tmp_path):
    wiki = Wiki(refusal(503, "Tue, 22 Dec 2026 03:31:10 GMT"), httpx.Response(200, json=answer()))
    clock = Clock()
    client(tmp_path, wiki, clock).fetch(TITLE)
    assert clock.slept == [70.0]


@pytest.mark.parametrize("raw", [None, "0", "-3", "nan", "inf", "soon"])
def test_no_usable_retry_after_waits_the_default(tmp_path, raw):
    wiki, clock = Wiki(refusal(retry_after=raw), httpx.Response(200, json=answer())), Clock()
    client(tmp_path, wiki, clock).fetch(TITLE)
    assert clock.slept == [5.0]


@pytest.mark.parametrize(
    "failure",
    [
        lambda: refusal(429),
        lambda: refusal(503),
        lambda: httpx.ConnectError(f"failed with {UA}"),
        lambda: httpx.ReadTimeout("late"),
    ],
)
def test_three_tries_then_unavailable(tmp_path, failure):
    wiki, clock = Wiki(*(failure() for _ in range(4))), Clock()
    with pytest.raises(WikipediaError) as exc:
        client(tmp_path, wiki, clock).fetch(TITLE)
    assert len(wiki.requests) == 3
    assert clock.slept == [5.0, 10.0]
    assert TITLE in str(exc.value)
    assert "secret page" not in str(exc.value)
    assert UA not in f"{exc.value} {exc.value!r}"
    assert exc.value.__context__ is None  # a transport error holds the request and its headers
    assert PageArchive(tmp_path).pages(TITLE) == []


def test_a_long_wait_is_an_error_at_once(tmp_path):
    wiki, clock = Wiki(refusal(retry_after="121")), Clock()
    with pytest.raises(WikipediaError, match="121 s"):
        client(tmp_path, wiki, clock).fetch(TITLE)
    assert (len(wiki.requests), clock.slept) == (1, [])


def test_an_absurd_wait_is_an_error_not_a_crash(tmp_path):
    wiki, clock = Wiki(refusal(retry_after="1e300")), Clock()
    with pytest.raises(WikipediaError, match="wants a wait"):
        client(tmp_path, wiki, clock).fetch(TITLE)
    assert (len(wiki.requests), clock.slept) == (1, [])


def test_the_longest_wait_accepted(tmp_path):
    wiki, clock = Wiki(refusal(retry_after="120"), httpx.Response(200, json=answer())), Clock()
    client(tmp_path, wiki, clock).fetch(TITLE)
    assert clock.slept == [120.0]


def test_a_wait_asked_on_one_page_holds_for_the_next(tmp_path):
    """Retry-After is about the caller, not the page: the run's other pages wait too."""
    wiki, clock = Wiki(refusal(retry_after="3600"), httpx.Response(200, json=answer())), Clock()
    wikipedia = client(tmp_path, wiki, clock)
    with pytest.raises(WikipediaError):
        wikipedia.fetch(TITLE)
    with pytest.raises(WikipediaError, match="3600 s") as exc:
        wikipedia.fetch("List of S&P 500 companies")
    assert "List of S&P 500 companies" in str(exc.value)
    assert (len(wiki.requests), clock.slept) == (1, [])
    clock.time += timedelta(seconds=3590)
    assert wikipedia.fetch(TITLE).revision == 1391748949
    assert clock.slept == [10.0]


def test_a_short_wait_left_over_is_slept_before_the_next_page(tmp_path):
    refusals = [refusal(retry_after="30") for _ in range(3)]
    wiki, clock = Wiki(*refusals, httpx.Response(200, json=answer())), Clock()
    wikipedia = client(tmp_path, wiki, clock)
    with pytest.raises(WikipediaError):
        wikipedia.fetch(TITLE)
    wikipedia.fetch(TITLE)
    assert clock.slept == [30.0, 30.0, 30.0]


@pytest.mark.parametrize("status", [301, 400, 403, 404])
def test_another_refusal_is_not_tried_again(tmp_path, status):
    wiki, clock = Wiki(refusal(status)), Clock()
    with pytest.raises(WikipediaError, match=str(status)):
        client(tmp_path, wiki, clock).fetch(TITLE)
    assert (len(wiki.requests), clock.slept) == (1, [])


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        (json.dumps({"error": {"code": "missingtitle", "info": "x"}}).encode(), "missingtitle"),
        (b"<html>not json</html>", "not JSON"),
        (b"\xff\xfe\x00", "not JSON"),
        (b"[]", "no page"),
        (json.dumps({"parse": {"text": HTML}}).encode(), "no revision"),
        (json.dumps({"parse": {"revid": 0, "text": HTML}}).encode(), "no revision"),
        (json.dumps({"parse": {"revid": 12, "text": {"*": HTML}}}).encode(), "no text"),
        (json.dumps({"parse": {"revid": 12, "text": " "}}).encode(), "no text"),
    ],
)
def test_api_error_and_bad_json(tmp_path, body, reason):
    wiki = Wiki(httpx.Response(200, content=body))
    with pytest.raises(WikipediaError, match=reason) as exc:
        client(tmp_path, wiki).fetch(TITLE)
    assert TITLE in str(exc.value)
    assert len(wiki.requests) == 1
    (stored,) = (tmp_path / "wikipedia").rglob("*.bin")
    assert stored.read_bytes() == body
    assert PageArchive(tmp_path).pages(TITLE) == []


def test_archive_layout_and_order(tmp_path):
    archive = PageArchive(tmp_path)
    late, early = NOW, NOW - timedelta(days=1)
    path = archive.put(TITLE, 200, json.dumps(answer("<p>b</p>", 2)).encode(), late)
    archive.put(TITLE, 200, json.dumps(answer("<p>a</p>", 1)).encode(), early)
    archive.put(TITLE, 429, json.dumps(answer("<p>c</p>", 3)).encode(), early)
    archive.put("Another page", 200, json.dumps(answer("<p>d</p>", 4)).encode(), early)
    assert path.parent.parent == tmp_path / "wikipedia"
    assert path.name.startswith("20261222T033000000000Z-") and path.suffix == ".bin"
    meta = json.loads(path.with_suffix(".json").read_text())
    assert (meta["title"], meta["status"]) == (TITLE, 200)
    assert meta["fetched_at"] == "2026-12-22T03:30:00+00:00"
    assert archive.pages(TITLE) == [
        Page(TITLE, 1, early, "<p>a</p>"),
        Page(TITLE, 2, late, "<p>b</p>"),
    ]
    assert archive.pages("Never asked") == []


def test_archive_keeps_what_it_has(tmp_path):
    archive, body = PageArchive(tmp_path), json.dumps(answer()).encode()
    path = archive.put(TITLE, 200, body, NOW)
    before = path.stat().st_mtime_ns
    assert archive.put(TITLE, 200, body, NOW) == path
    assert path.stat().st_mtime_ns == before
    path.with_suffix(".json").unlink()  # killed between the answer and its sidecar
    assert archive.pages(TITLE) == []
    archive.put(TITLE, 200, body, NOW)
    assert len(archive.pages(TITLE)) == 1


def test_archive_damaged_answer_is_an_error(tmp_path):
    archive = PageArchive(tmp_path)
    path = archive.put(TITLE, 200, json.dumps(answer()).encode(), NOW)
    path.write_bytes(json.dumps(answer("<p>other</p>")).encode())
    with pytest.raises(ValueError, match="corrupted"):
        archive.pages(TITLE)
    path.unlink()
    with pytest.raises(ValueError, match="corrupted"):
        archive.pages(TITLE)


def test_the_newest_pages_without_the_older_ones(tmp_path):
    """A night reads the last pages of an archive of years, not all of it."""
    archive = PageArchive(tmp_path)
    paths = []
    for hour in range(4):
        body = json.dumps(answer(revision=hour + 1)).encode()
        paths.append(archive.put(TITLE, 200, body, NOW + timedelta(hours=hour)))
    archive.put(TITLE, 429, b"slow down", NOW + timedelta(hours=9))
    paths[0].write_bytes(b"damaged")  # read only when it is reached
    newest = archive.read(TITLE, newest_first=True)
    assert [next(newest).revision, next(newest).revision, next(newest).revision] == [4, 3, 2]
    with pytest.raises(ValueError, match="corrupted"):
        next(newest)
    assert list(archive.read("another page", newest_first=True)) == []


@pytest.mark.parametrize("damage", ["cut", "no answer", "sidecar cut", "sidecar without a time"])
def test_a_damaged_answer_can_be_left_out(tmp_path, damage):
    archive, good = PageArchive(tmp_path), json.dumps(answer(revision=1)).encode()
    archive.put(TITLE, 200, good, NOW)
    path = archive.put(TITLE, 200, json.dumps(answer(revision=2)).encode(), NOW + timedelta(days=1))
    sidecar = path.with_suffix(".json")
    if damage == "cut":
        path.write_bytes(path.read_bytes()[:-10])
    elif damage == "no answer":
        path.unlink()
    elif damage == "sidecar cut":
        sidecar.write_bytes(sidecar.read_bytes()[:-10])
    else:
        sidecar.write_text(json.dumps({"title": TITLE, "status": 200, "sha256": "0"}))
    # what a Mac leaves on a share: not ours
    (path.parent / f"._{path.name}").write_bytes(b"\x00\x05\x16\x07")
    (path.parent / f"._{sidecar.name}").write_bytes(b"\x00\x05\x16\x07")
    said = []
    left = archive.read(TITLE, newest_first=True, damaged=said.append)
    assert [page.revision for page in left] == [1]
    assert len(said) == 1 and "corrupted" in said[0] and str(tmp_path) not in said[0]
    with pytest.raises(ValueError, match="corrupted"):
        archive.pages(TITLE)
    if damage != "no answer":
        assert archive.last_answer(TITLE) == NOW + timedelta(days=1)


def test_the_time_of_the_last_answer(tmp_path):
    archive = PageArchive(tmp_path)
    assert archive.last_answer(TITLE) is None
    archive.put(TITLE, 200, json.dumps(answer()).encode(), NOW)
    assert archive.last_answer(TITLE) == NOW
    refused = NOW + timedelta(days=1, microseconds=7)
    archive.put(TITLE, 503, b"", refused)
    assert archive.last_answer(TITLE) == refused
    # a run killed before the sidecar: an answer came all the same
    later = archive.put(TITLE, 200, b"{}", refused + timedelta(days=1))
    later.with_suffix(".json").unlink()
    assert archive.last_answer(TITLE) == refused + timedelta(days=1)
    assert archive.last_answer("another page") is None


def test_archive_needs_a_time_zone(tmp_path):
    with pytest.raises(ValueError, match="time zone"):
        PageArchive(tmp_path).put(TITLE, 200, b"{}", datetime(2026, 12, 22))


@pytest.mark.parametrize("env", [{}, {USER_AGENT_ENV: ""}, {USER_AGENT_ENV: "   "}])
def test_user_agent_required_and_never_shown(env):
    with pytest.raises(ValueError, match="MOF_WIKIPEDIA_USER_AGENT"):
        user_agent_from_env(env)


def test_user_agent_read(monkeypatch):
    assert user_agent_from_env({USER_AGENT_ENV: f" {UA} "}) == UA
    monkeypatch.setenv(USER_AGENT_ENV, UA)
    assert user_agent_from_env() == UA


@pytest.mark.parametrize("value", ["", "  ", "tool (é@example.org)", "tool\r\nX-Other: 1"])
def test_user_agent_that_cannot_be_sent(tmp_path, value):
    for make in (
        lambda: user_agent_from_env({USER_AGENT_ENV: value}),
        lambda: WikipediaClient(value, archive=PageArchive(tmp_path)),
    ):
        with pytest.raises(ValueError, match=USER_AGENT_ENV) as exc:
            make()
        assert "example.org" not in f"{exc.value} {exc.value!r}"
        assert "X-Other" not in f"{exc.value} {exc.value!r}"


def test_user_agent_not_in_the_repr(tmp_path):
    wikipedia = client(tmp_path, Wiki())
    assert UA not in f"{wikipedia!r} {wikipedia}"
    wikipedia.close()
