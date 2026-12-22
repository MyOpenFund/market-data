"""One run of the compositions: from the archived pages to the rows that the store lacks.

``work_out`` asks the pages when it has a client, then computes from the archive only; it lands
nothing (``pipeline.compositions`` does). For each index, on its own: a first build when the store
holds none of its compositions (or ``rebuild``), else a step forward from what is published
(``timeline``); then the rows (``rows``), then the links of every index together (``links``).

Which page is read
- The newest archived answer that can be read. A page refused, or one that cannot be used (an
  emptied table, a file damaged since), leaves its place to the one before it: a change announced
  there applies on its day. The index is then ``unavailable``, and its compositions are not
  refreshed.
- An index without any usable page is an ``error``: nothing is said of it.

A conflict
- Lands nothing. It began with the first session, going back from tonight, whose pages do not
  agree either: the archive is replayed from the newest page back, on the compositions published
  today (a conflict lands none), ``REPLAY_DAYS`` at most.
- The list of the last night without a conflict is what a rename is recognised with, and that
  night's rows are those the links follow while the conflict lasts.

Dates without a change
- ``FILL_DAYS``: readers close a composition after 45 days, and 21 gaps between two changes of the
  S&P 500 since 2015 are longer. The same members are repeated between two dates further apart.
- ``links.cut_days``: a ticker passes from one company to another inside the index. The same
  members are repeated on that day: readers look a ticker up on the date of a composition, and
  would keep the old company until the next one. A day may come from the other index's page: they
  are worked out for all of them together, each index then takes its own.
- ``refresh_days``: past them without a new date, one composition dated on the last session
  opened. Only when both pages were read in this run: a composition that nobody checks must grow
  old, for the guard on its age to see it.

Dates of knowledge (``rows.known_for``), so that what a past run read never changes
- First build: everything is history, this run being its first fetch.
- Built again: history is what the page of the first build had already. When that page or its
  date is lost, only what is older than the first published date is history: nothing else proves
  that a night did not read a store without it.
- Any other run: an entry or exit gets its opening when the last page read before that opening
  had it, and when no run came in between.
- ``Traces`` keeps the times of the runs, whatever their outcome: Wikipedia's answers alone would
  hide a run that got none.
"""

from __future__ import annotations

import json
from bisect import bisect_right
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.contracts.standard.market import INDEX_CHANGES, INDEX_SNAPSHOTS
from open_data_store.market.membership import DEFAULT_STALENESS_DAYS

from market_data._calendars import NEXT_SESSION_MARGIN
from market_data.archive import _publish
from market_data.compositions.links import Links, _symbol_rows, cut_days, link_rows, spells
from market_data.compositions.pages import (
    _STAMP,
    INDEX_PAGES,
    SOURCE,
    Change,
    IndexPages,
    PageArchive,
    PageError,
    WikipediaClient,
    WikipediaError,
    _time_of,
    parse_changes,
    parse_members,
)
from market_data.compositions.rows import (
    Known,
    _opening,
    change_rows,
    known_for,
    published_compositions,
    snapshot_rows,
)
from market_data.compositions.timeline import (
    Correction,
    Outcome,
    _moves,
    _session_days,
    advance,
    first_build,
)
from market_data.index_calendar import RULES
from market_data.resolve.mapping import _is_open, _overlaps

__all__ = [
    "BLOCKED",
    "ERROR",
    "FILL_DAYS",
    "REPLAY_DAYS",
    "UNAVAILABLE",
    "IndexRun",
    "Traces",
    "Worked",
    "members_by_year",
    "work_out",
]

BLOCKED = ("conflict", "refused")  # the outcomes that land nothing
UNAVAILABLE = "unavailable"  # a page of the index was not read in this run
ERROR = "error"  # no usable page of the index at all
# Two published dates are never further apart: well under the 45 days a composition is valid.
FILL_DAYS = 30
# How far back a conflict is followed: past it, no composition is valid any more.
REPLAY_DAYS = DEFAULT_STALENESS_DAYS
_NEVER = datetime(1900, 1, 1, tzinfo=UTC)
_DAY = timedelta(days=1)
_TICK = timedelta(microseconds=1)

_Held = Mapping[date, frozenset[str]]
_Key = tuple[date, str, str]  # effective date, kind, symbol


# --- sessions -------------------------------------------------------------------------------------


def last_opened(mic: str, at: datetime) -> date:
    """The last session whose opening is not after ``at``."""
    day = at.astimezone(UTC).date()
    for _ in range(NEXT_SESSION_MARGIN.days):
        if _opening(mic, day) <= at:  # on a day without a session, the opening of the next one
            return day
        day -= _DAY
    raise ValueError(f"no session of {mic} in the two weeks before {at.isoformat()}")


def _sessions_since(mic: str, first: date, last: date) -> int:
    """The sessions after ``first``, ``last`` included."""
    days = _session_days(mic, first.year, last.year)
    return bisect_right(days, last) - bisect_right(days, first)


# --- the times of the runs ------------------------------------------------------------------------


class Traces:
    """When the runs that may write took place: ``<archive>/wikipedia/_runs/<UTC time>-<what>.json``
    (no page title begins with an underscore), never rewritten. ``what``: ``run`` for each of
    them, before anything is worked out; ``first-build-<index>`` for the history of an index."""

    RUN = "run"

    def __init__(self, archive: PageArchive) -> None:
        self._dir = archive.root / SOURCE / "_runs"

    def leave(self, what: str, at: datetime) -> None:
        self._dir.mkdir(parents=True, exist_ok=True)
        path = self._dir / f"{at.astimezone(UTC).strftime(_STAMP)}-{what}.json"
        _publish(path, json.dumps({"what": what, "clock": at.isoformat()}).encode())

    def newest(self, what: str) -> datetime | None:
        times = (_time_of(path.name) for path in self._dir.glob(f"*-{what}.json"))
        return max(filter(None, times), default=None)

    @staticmethod
    def first_build(index_code: str) -> str:
        return f"first-build-{index_code}"


# --- the pages ------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Read:
    at: datetime
    revision: int
    rows: tuple


class _Reads:
    """The usable answers of one page, newest first, read and parsed when they are asked for."""

    def __init__(self, archive: PageArchive, title: str, parse: Callable, rule: IndexPages) -> None:
        self.title = title
        self.unusable: str | None = None  # why the newest page is left out
        self._have: list[_Read] = []
        self._rest = self._usable(archive, parse, rule)

    def _left_out(self, reason: str) -> None:
        if not self._have and self.unusable is None:
            self.unusable = reason

    def _usable(self, archive: PageArchive, parse: Callable, rule: IndexPages) -> Iterator[_Read]:
        for page in archive.read(self.title, newest_first=True, damaged=self._left_out):
            try:
                rows = parse(page, rule)
            except PageError as exc:
                self._left_out(str(exc))
                continue
            self._have.append(_Read(page.fetched_at, page.revision, rows))
            yield self._have[-1]

    def until(self, limit: datetime) -> _Read | None:
        """The newest one read at ``limit`` at the latest."""
        found = next((read for read in self._have if read.at <= limit), None)
        return found or next((read for read in self._rest if read.at <= limit), None)


@dataclass(frozen=True)
class _Pair:
    """What the two pages of an index said at one time."""

    members: _Read
    changes: _Read

    @property
    def at(self) -> datetime:
        return max(self.members.at, self.changes.at)


def _keys(changes: Iterable[Change]) -> set[_Key]:
    return {(c.effective, c.kind, c.symbol) for c in changes}


# --- one index ------------------------------------------------------------------------------------


@dataclass(frozen=True)
class IndexRun:
    """What the run gives for one index. ``problems``, ``outcome`` and what follows it are
    private: they hold names or lead to them."""

    status: str
    # "+LNG", "-ARE": the entries and exits of the last session opened, and those that the run
    # brings for an earlier one, then with their date ("+LNG 2026-12-18")
    changes: tuple[str, ...] = ()
    # the published ones that this run moves or takes back, with their dates
    withdrawn: tuple[str, ...] = ()
    conflict_sessions: int = 0  # since the conflict began; 0 on its first session, or without one
    unavailable: bool = False  # a page asked was not read, also when what is left is a conflict
    unusable: bool = False  # the newest page was read, and cannot be used
    first: bool = False  # these rows are the first of the index
    # the oldest composition of the store, when it is after the first date asked: a first build
    # killed between two batches (the newest are landed first), or a date moved back since
    short: date | None = None
    pages: tuple[tuple[str, int, datetime], ...] = ()  # title, revision, when read
    problems: tuple[str, ...] = ()  # page titles and reasons
    outcome: Outcome | None = None
    tables: tuple[pa.Table, ...] = ()  # snapshots, changes


@dataclass(frozen=True)
class _Run:
    """What every index of a run shares."""

    archive: PageArchive
    snapshots: pa.Table
    changes: pa.Table
    identifiers: pa.Table
    corrections: Sequence[Correction]
    daily_code: str
    since: date
    clock: datetime
    last_run: datetime | None
    lag_sessions: int
    refresh_days: int
    rebuild: bool
    past: bool

    def same_company(self, old: str, new: str) -> bool:
        """The daily source gives both tickers to one instrument: the newest holder of each. Its
        mapper continues an instrument under a new ticker by the composite FIGI."""

        def holder(symbol: str) -> str | None:
            token = f"{self.daily_code}:{symbol}"
            rows = [
                row
                for row in _symbol_rows(self.identifiers, (self.daily_code, SOURCE), [symbol])
                if row["id_value"] == token and _is_open(row)
            ]
            newest = max((row["valid_date"] for row in rows), default=None)
            held = {row["instrument_id"] for row in rows if row["valid_date"] == newest}
            return held.pop() if len(held) == 1 else None

        found = holder(old)
        return found is not None and found == holder(new)


class _Index:
    """One index: ``look`` at its pages, then ``finish`` with the cut days of every index."""

    done: IndexRun | None = None  # known once looked at, when nothing is to land
    new: dict[date, frozenset[str]]  # the dates to hold
    held: _Held  # every composition, with them
    page_rows: tuple[Change, ...] | None  # the rows the links follow; None: not known

    def __init__(self, shared: _Run, rule: IndexPages) -> None:
        self.shared, self.rule, self.mic = shared, rule, RULES[rule.index_code].mic
        self.members = _Reads(shared.archive, rule.members_title, parse_members, rule)
        self.changes = _Reads(shared.archive, rule.changes_title, parse_changes, rule)
        self.published = published_compositions(shared.snapshots, rule.index_code)
        self.build = shared.rebuild or shared.past or not self.published
        self.opened = last_opened(self.mic, shared.clock)

    def pair(self, limit: datetime) -> _Pair | None:
        members, changes = self.members.until(limit), self.changes.until(limit)
        return _Pair(members, changes) if members and changes else None

    def judge(self, pair: _Pair, opened: date, previous: Sequence = ()) -> Outcome:
        shared = self.shared
        pages = self.rule, pair.members.rows, pair.changes.rows, shared.corrections
        common: dict[str, Any] = {
            "opened": opened,
            "lag_sessions": shared.lag_sessions,
            "list_read": last_opened(self.mic, pair.members.at),
        }
        if self.build:
            return first_build(*pages, since=shared.since, **common)
        return advance(
            *pages,
            published=self.published,
            previous=previous,
            same_company=shared.same_company,
            **common,
        )

    def before(self) -> tuple[_Pair | None, date]:
        """The pages of the last earlier session without a conflict, and the first session of the
        conflict that follows it (tonight's when there is none in between)."""
        began, limit = self.opened, _opening(self.mic, self.opened) - _TICK
        first = self.shared.since if self.build else max(self.published)
        while pair := self.pair(limit):
            session = last_opened(self.mic, pair.at)
            if (self.opened - session).days > REPLAY_DAYS:
                break
            if session < first:
                # a composition landed after these pages were read: they were not in conflict
                return (None if self.build else pair), began
            if self.judge(pair, session).status not in BLOCKED:
                return pair, began
            began, limit = session, _opening(self.mic, session) - _TICK
        return None, began

    def look(self, asked: Mapping[str, datetime | str] | None) -> None:
        """``asked``: title -> when its page was read, or why it was not; None: asked nothing."""
        shared, reads = self.shared, (self.members, self.changes)
        self.held, self.page_rows = self.published, None
        tonight = self.pair(shared.clock)
        answers = {read.title: (asked or {}).get(read.title) for read in reads}
        problems = [said for said in answers.values() if isinstance(said, str)]
        problems += [read.unusable for read in reads if read.unusable]
        oldest = min(self.published, default=shared.since)
        common: dict[str, Any] = {
            "unusable": any(read.unusable for read in reads),
            # built again, the history gets its beginning
            "short": oldest if oldest > shared.since and not shared.rebuild else None,
        }
        if tonight is None:
            absent = [
                f"Wikipedia page {read.title!r}: no usable answer in the archive"
                for read in reads
                if read.until(shared.clock) is None
            ]
            self.done = IndexRun(
                status=ERROR,
                unavailable=asked is not None,
                problems=(*problems, *absent),
                **common,
            )
            return
        used = tonight.members, tonight.changes
        fresh = all(answers[r.title] == u.at for r, u in zip(reads, used, strict=True))
        unavailable = asked is not None and not fresh
        common |= {
            "unavailable": unavailable,
            "problems": tuple(problems),
            "pages": tuple((r.title, u.revision, u.at) for r, u in zip(reads, used, strict=True)),
        }

        good, began = (None, self.opened) if self.build else self.before()
        outcome = self.judge(tonight, self.opened, good.members.rows if good else ())
        if outcome.status in BLOCKED:
            if self.build:
                good, began = self.before()
            self.page_rows = good.changes.rows if good else None
            self.done = IndexRun(
                status=outcome.status,
                conflict_sessions=_sessions_since(self.mic, began, self.opened),
                outcome=outcome,
                **common,
            )
            return
        self.outcome, self.common, self.page_rows = outcome, common, tonight.changes.rows
        self.new, self.held = self.complete(outcome, fresh)

    def finish(self, cuts: Iterable[date]) -> IndexRun:
        """What the run gives, the index holding a composition on each of ``cuts`` too."""
        if self.done is not None:
            return self.done
        shared, outcome, code = self.shared, self.outcome, self.rule.index_code
        self.fill(cuts)
        if shared.past:
            return IndexRun(status=outcome.status, outcome=outcome, **self.common)
        new, held = self.new, self.held
        moves = {day: _moves(held[last], held[day], day) for last, day in pairwise(held)}
        options: dict[str, Any] = {
            "known": self.known(moves),
            "fetched_at": shared.clock,
            "whole": shared.rebuild,
        }
        # both before either is landed: the changes are dated against what the store has now
        tables = (
            snapshot_rows(code, new, shared.snapshots, **options),
            change_rows(code, new, shared.snapshots, shared.changes, **options),
        )
        brought = moves.get(self.opened, set())
        if not self.build:
            brought = brought | _keys(outcome.applied)
        return IndexRun(
            status=UNAVAILABLE if self.common["unavailable"] else outcome.status,
            changes=self.said(brought),
            withdrawn=self.said(_keys(outcome.withdrawn), dated=True),
            first=not self.published,
            outcome=outcome,
            tables=tables,
            **self.common,
        )

    def said(self, keys: Iterable[_Key], dated: bool = False) -> tuple[str, ...]:
        return tuple(
            sorted(
                f"{'+' if kind == 'add' else '-'}{symbol}"
                + (f" {day}" if dated or day != self.opened else "")
                for day, kind, symbol in keys
            )
        )

    def complete(self, outcome: Outcome, fresh: bool) -> tuple[dict, dict]:
        """The dates to hold, that of a quiet week included, and every composition of the index
        once they are."""
        new, held = dict(outcome.compositions), dict(self.published)
        if self.shared.past:  # before what is published, which stays what it is
            new = {day: new[day] for day in new if not held or day < min(held)}
        if self.shared.rebuild:  # a history built again holds on the published dates it skips
            for day in held:
                if before := [d for d in new if d <= day]:
                    held[day] = new[max(before)]
        held |= new
        newest = max(held)
        if fresh and (self.opened - newest).days > self.shared.refresh_days:
            new[self.opened] = held[self.opened] = held[newest]
        return new, dict(sorted(held.items()))

    def fill(self, cuts: Iterable[date]) -> None:
        """The other dates that bring no change (module docstring)."""
        new, held = self.new, dict(self.held)
        for day in sorted(set(cuts) - held.keys()):
            new[day] = held[day] = held[max(d for d in held if d < day)]
        for last, following in pairwise(sorted(held)):
            day = last + timedelta(days=FILL_DAYS)
            while day < following:
                new[day] = held[day] = held[last]
                day += timedelta(days=FILL_DAYS)
        self.held = dict(sorted(held.items()))

    def known(self, moves: Mapping[date, set[_Key]]) -> Callable[[date], Known]:
        """``rows.known_for`` of a date, for this run (module docstring)."""
        clock, first_fetch, last_run = self.shared.clock, _NEVER, self.shared.last_run
        page: _Read | None = None
        if not self.published:
            first_fetch = clock
        elif self.build:
            last_run = None
            first_fetch, page = self.original()

        def first_seen(day: date) -> datetime:
            opening, mine, has = _opening(self.mic, day), moves.get(day, set()), page
            if self.build:
                if has is None:
                    return first_fetch
            elif mine and clock < opening + _DAY:
                has = self.changes.until(opening)
            return has.at if has and mine <= _keys(has.rows) else clock

        def known(day: date) -> Known:
            return known_for(
                day,
                first_fetch=first_fetch,
                first_seen=first_seen(day),
                last_run=last_run,
                now=clock,
                mic=self.mic,
            )

        return known

    def original(self) -> tuple[datetime, _Read | None]:
        """The clock of the first build and the page of changes it read. When either is lost, the
        opening of the first published date and no page: the first build is not older."""
        archive, page = self.shared.archive, None
        built = Traces(archive).newest(Traces.first_build(self.rule.index_code))
        answers = archive.read(self.rule.changes_title, damaged=lambda reason: None)
        for answer in answers if built else ():
            if answer.fetched_at > built:
                break
            try:
                rows = parse_changes(answer, self.rule)
            except PageError:
                continue
            page = _Read(answer.fetched_at, answer.revision, rows)
        if built and page:
            return built, page
        return _opening(self.mic, min(self.published)), None


# --- the run --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Worked:
    """The run, nothing landed yet. ``link_again``: the links once the daily mapping has moved,
    from its rows and a clock later than this run's; None when the rows of an index of the store
    are not known: the links then stay as they are."""

    clock: datetime
    requests: int
    indices: dict[str, IndexRun]
    snapshots: pa.Table
    changes: pa.Table
    links: Links
    link_again: Callable[[pa.Table, datetime], Links] | None
    # index -> year -> its members, and how many of them have no instrument (``members_by_year``)
    by_year: dict[str, dict[int, tuple[int, int]]]
    held: dict[str, _Held]  # every composition of each index, those of the run included


def members_by_year(
    held: Mapping[str, _Held], links: Links, opened: date
) -> dict[str, dict[int, tuple[int, int]]]:
    """By index and year, up to ``opened``: the symbols that were members, and those of them
    without an instrument on some of their days there. Each symbol counts once a year."""
    gaps: dict[str, list[tuple[date, date | None]]] = defaultdict(list)
    for symbol, start, end in links.unresolved:
        gaps[symbol].append((start, end))
    out = {}
    for code, history in held.items():
        members: dict[int, set[str]] = defaultdict(set)
        lacking: dict[int, set[str]] = defaultdict(set)
        for day, following in pairwise([*sorted(history), opened + _DAY]):
            for year in range(day.year, (following - _DAY).year + 1):
                window = max(day, date(year, 1, 1)), min(following, date(year + 1, 1, 1))
                members[year] |= history[day]
                lacking[year] |= {
                    symbol
                    for symbol in history[day] & gaps.keys()
                    if any(_overlaps(gap, window) for gap in gaps[symbol])
                }
        out[code] = {year: (len(members[year]), len(lacking[year])) for year in sorted(members)}
    return out


def unresolved_today(links: Links, clock: datetime) -> tuple[str, ...]:
    """The symbols of the current members without an instrument: private."""
    today = clock.astimezone(UTC).date()
    return tuple(sorted({s for s, _, end in links.unresolved if end is None or end > today}))


def _titles(rules: Iterable[IndexPages]) -> list[str]:
    return [title for rule in rules for title in (rule.members_title, rule.changes_title)]


def _ask(client: WikipediaClient, rules: Iterable[IndexPages]) -> dict[str, datetime | str]:
    """Title -> when its page was read, or why it was not. One request at a time."""
    asked: dict[str, datetime | str] = {}
    for title in _titles(rules):
        try:
            asked[title] = client.fetch(title).fetched_at
        except WikipediaError as exc:
            asked[title] = str(exc)
    return asked


def work_out(
    rules: Sequence[IndexPages],
    *,
    client: WikipediaClient | None,
    archive: PageArchive,
    snapshots: pa.Table,
    changes: pa.Table,
    identifiers: pa.Table,
    corrections: Sequence[Correction],
    daily_code: str,
    since: date,
    now: Callable[[], datetime],
    lag_sessions: int,
    refresh_days: int,
    rebuild: bool,
    trace: bool,
    past: bool = False,
) -> Worked:
    """The run (module docstring). ``client``: None asks nothing. ``now`` is read once the pages
    are there: that time is the clock of the run. ``trace``: the run may land rows, it leaves its
    time in the archive (``Traces``). ``past``: to look only, nothing to land: the compositions from
    ``since`` to the first published date, walking back from today's list, then the published ones
    as they are (``held``), and the links of them all."""
    traces = Traces(archive)
    # Before this run asks anything: its own answers are not a run in between. On any index: a run
    # for the other one read a store without this one's changes too. An answer counts as well as a
    # trace: a run killed between the two.
    pages = {**INDEX_PAGES, **{rule.index_code: rule for rule in rules}}.values()
    times = [traces.newest(Traces.RUN), *map(archive.last_answer, _titles(pages))]
    last_run = max(filter(None, times), default=None)
    asked = None if client is None else _ask(client, rules)
    clock = now().astimezone(UTC)
    if trace:
        traces.leave(Traces.RUN, clock)
    shared = _Run(
        archive=archive,
        snapshots=snapshots,
        changes=changes,
        identifiers=identifiers,
        corrections=corrections,
        daily_code=daily_code,
        since=since,
        clock=clock,
        last_run=last_run,
        lag_sessions=lag_sessions,
        refresh_days=refresh_days,
        rebuild=rebuild,
        past=past,
    )
    indices = {rule.index_code: _Index(shared, rule) for rule in rules}
    for index in indices.values():
        index.look(asked)

    # every index of the store at once, also those this run did not look at
    held = {code: index.held for code, index in indices.items()}
    rows = {code: index.page_rows for code, index in indices.items()}
    mine = snapshots.filter(pc.equal(snapshots["source_code"], SOURCE))
    for code in set(pc.unique(mine["index_code"]).to_pylist()) - held.keys():
        held[code], rows[code] = published_compositions(mine, code), None
        if rule := INDEX_PAGES.get(code):
            page = _Reads(archive, rule.changes_title, parse_changes, rule).until(clock)
            rows[code] = page.rows if page else None
    held = {code: compositions for code, compositions in held.items() if compositions}
    given = {code: rows[code] or () for code in held}, corrections
    opened = last_opened(RULES[rules[0].index_code].mic, clock)
    cuts = cut_days(held, *given, opened=opened)
    done = {code: index.finish(cuts.get(code, ())) for code, index in indices.items()}
    if trace:
        for code in (code for code, index in done.items() if index.first):
            traces.leave(Traces.first_build(code), clock)
    held |= {code: index.held for code, index in indices.items() if code in held}
    memberships = spells(held, *given, opened=opened)

    def link(identifiers: pa.Table, known_at: datetime) -> Links:
        return link_rows(
            memberships, corrections, identifiers, daily_code, opened=opened, known_at=known_at
        )

    links, link_again = link(identifiers, clock), link
    if any(rows[code] is None for code in held):
        # without its rows, a ticker that changed hands inside an index would be one company
        links, link_again = Links(links.rows.slice(0, 0), links.unresolved), None

    tables = [index.tables for index in done.values() if index.tables]
    empty = INDEX_SNAPSHOTS.schema.empty_table(), INDEX_CHANGES.schema.empty_table()
    both = [pa.concat_tables(each) for each in zip(empty, *tables, strict=True)]
    requests, by_year = 0 if asked is None else len(asked), members_by_year(held, links, opened)
    return Worked(clock, requests, done, *both, links, link_again, by_year, held)
