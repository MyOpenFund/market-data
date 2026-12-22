"""The composition of an index at each date, from its two Wikipedia pages (no I/O but the
corrections file).

The dated changes say when, today's list of members checks the result. ``first_build`` walks back
from the list; ``advance`` then only moves forward from what is published. Two pages that disagree
beyond the tolerances are a ``conflict``: no date is given, and what is published stays.
``refused`` is a conflict too for the caller, with a stronger suspicion: many symbols disagree, the
size makes no sense, or the page of changes is cut short. On neither may a caller land anything,
a snapshot that only refreshes the date included: the next runs count from the newest one.

What is followed
- The page's rows and the corrections. An ``ignore_*`` correction takes a row out, and takes its
  published change back. A correction for an entry or an exit replaces the dates the page gives
  for it.
- One row for one entry or exit: of two entries of a symbol without an exit between them (or the
  reverse), the later one. Two changes of one symbol on one day (a share class replaced by
  another under the same ticker) leave it as it was.
- In date order from the first published date, each change on the composition the earlier ones
  give: an entry and an exit that arrive the same night are both applied.

What happens to a published change without its row, at most ``trust_sessions`` sessions old
- The page gives the same change at another date within ``trust_sessions`` sessions: it moves
  there, earlier or later, a coming date included.
- The list does not show it either: nothing says any more that it happened, it is taken back from
  its date on (a false row lived one night). It comes back with its row.
- The list shows it: only the row is missing, it stays, as every older one does. A page cut in
  half looks the same, and only a correction takes an old change back.
A rename we saw in the list never had a row: the same rules hold for its exit and entry together.

What is tolerated between the composition and the list
- late: the list does not show the symbol's last change, which is at most ``lag_sessions``
  sessions old, its own day being the first.
- early: the list shows a change dated in the coming ``trust_sessions`` sessions, which is applied
  on its date. Farther ahead it is a conflict: a row with a wrong year looks the same.

What is not followed is in ``Outcome.set_aside``, counted by year in ``contradictions``
- A page row dated more than ``trust_sessions`` sessions before the newest published composition:
  a year typed wrong would rewrite a year of history. A correction for the same change confirms
  it. The limit counts from what is published, not from today, so that waiting settles nothing.
- A page row that changes nothing. When it is recent and nothing within ``lag_sessions`` sessions
  explains it (the same change at another date), it is a conflict: it is about a member known
  under another ticker, its two tickers are swapped, or a row is missing before it.

What the pages cannot say
- A row missing from the page of changes. ``advance`` sees it in the list the day it matters.
  Walking back nothing contradicts it, unless the list dates its members' entries (S&P 500):
  those the page does not have are in ``Outcome.undated``, and too many of them are ``refused``.
  The Nasdaq-100 list has no dates: there, only a page that begins after the first date, or that
  the list contradicts too often, is known to be cut short.
"""

from __future__ import annotations

import csv
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence, Set
from dataclasses import dataclass
from datetime import date, timedelta
from functools import lru_cache
from importlib import resources
from itertools import groupby, pairwise
from operator import itemgetter
from pathlib import Path

from market_data._calendars import calendar
from market_data.compositions.pages import _SYMBOL, INDEX_PAGES, Change, IndexPages, Listed
from market_data.index_calendar import RULES

__all__ = [
    "ACTIONS",
    "MAX_CONTRADICTIONS",
    "MAX_UNDATED",
    "TRUST_SESSIONS",
    "Correction",
    "Outcome",
    "advance",
    "first_build",
    "load_corrections",
]

# How far from now a page row is believed without a review: the longest usual notice, that of the
# quarterly S&P 500 changes (announced on a Friday evening for the Monday two weeks later).
TRUST_SESSIONS = 11
# First build: the share of the entries dated by the list that the page may lack. Measured on the
# S&P 500 pages of 2026-12-21, since 2015: 3.7 %, or 1.6 % with the corrections of the package (the
# three members left are dated wrongly by the list itself); with the rows of any one year removed at
# least 8.4 %, or 6.3 %. The page is thinner before: 4.2 % from 2010, 6 % from 2009, both refused.
MAX_UNDATED = 0.04
# First build: the share of the changes since the first date that the list may contradict, by index.
# Same pages for the S&P 500: 1.3 %, or none. None out of 257 for the Nasdaq-100 (2026-12-22),
# whose list dates nothing: this limit alone sees a page cut short, so it is lower. With the rows of
# any one year after the first removed, 0.8 % at least.
MAX_CONTRADICTIONS = {"SPX": 0.03, "NDX": 0.005}
_OPPOSITE = {"add": "remove", "remove": "add"}
_IGNORE = ("ignore_add", "ignore_remove")
ACTIONS = (*_OPPOSITE, "rename", *_IGNORE)
_COLUMNS = ("index_code", "effective", "action", "symbol", "new_symbol", "reference")

_Key = tuple[date, str, str]  # effective date, kind, symbol


# --- corrections ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Correction:
    """A reviewed fact the pages lack or have wrong. ``add`` and ``remove``: a change, on the date
    it was in force; ``rename``: ``symbol`` became ``new_symbol``; ``ignore_add`` and
    ``ignore_remove``: the page's row of that date and symbol is wrong."""

    index_code: str
    effective: date
    action: str
    symbol: str
    new_symbol: str | None
    reference: str


def _iso(text: str) -> date | None:
    try:
        day = date.fromisoformat(text)
    except ValueError:
        return None
    return day if day.isoformat() == text else None


def _read_corrections(name: str, text: str) -> list[Correction]:
    lines = [line for line in csv.reader(text.splitlines()) if line]
    header = [cell.strip() for cell in lines[0]] if lines else []
    if sorted(header) != sorted(_COLUMNS):
        raise ValueError(f"index corrections {name}: the columns must be {', '.join(_COLUMNS)}")
    out: list[Correction] = []
    problems: list[str] = []
    for number, line in enumerate(lines[1:], 1):
        if len(line) != len(header):
            problems.append(f"row {number}: {len(line)} cells, expected {len(header)}")
            continue
        row = dict(zip(header, (cell.strip() for cell in line), strict=True))
        day, new = _iso(row["effective"]), row["new_symbol"] or None
        rename = row["action"] == "rename"
        wrong = {
            "index_code": row["index_code"] not in INDEX_PAGES,
            "effective (YYYY-MM-DD)": day is None,
            f"action (one of {', '.join(ACTIONS)})": row["action"] not in ACTIONS,
            "symbol": not _SYMBOL.fullmatch(row["symbol"]),
            "new_symbol (another symbol for a rename, else empty)": (
                not (new and _SYMBOL.fullmatch(new) and new != row["symbol"])
                if rename
                else bool(new)
            ),
            "reference": not row["reference"],
        }
        bad = [what for what, is_wrong in wrong.items() if is_wrong]
        if bad:
            problems.append(f"row {number} ({','.join(line)}): bad {', '.join(bad)}")
            continue
        got = Correction(
            row["index_code"], day, row["action"], row["symbol"], new, row["reference"]
        )
        if rename and any(
            (c.index_code, c.effective, c.action) == (got.index_code, day, "rename")
            and (c.symbol == got.symbol) != (c.new_symbol == new)
            for c in out
        ):
            problems.append(f"row {number} ({','.join(line)}): another rename that day disagrees")
        out.append(got)
    if problems:
        raise ValueError(f"index corrections {name}: " + "; ".join(problems))
    return out


def load_corrections(extra: Path | None = None) -> tuple[Correction, ...]:
    """The corrections shipped with the package, then those of the operator's file ``extra`` (same
    columns). A bad row is a ``ValueError`` that lists every bad row of its file."""
    shipped = resources.files("market_data") / "data" / "index_compositions" / "corrections.csv"
    rows = _read_corrections(shipped.name, shipped.read_text(encoding="utf-8"))
    if extra is not None:
        rows += _read_corrections(extra.name, extra.read_text(encoding="utf-8-sig"))
    unique: dict[tuple, Correction] = {}
    for c in rows:
        unique.setdefault((c.index_code, c.effective, c.action, c.symbol, c.new_symbol), c)
    return tuple(unique.values())


# --- what the pages and the corrections say -------------------------------------------------------


@dataclass(frozen=True)
class Outcome:
    """What one run gives for one index. ``differences`` and ``set_aside`` hold names: private."""

    # refused | conflict | renamed | list_late | list_early | good: the first that is true
    status: str
    # the dates to hold, new or restated, oldest first; empty on conflict and refused
    compositions: Mapping[date, frozenset[str]]
    # the changes these dates bring; a rename is a remove and an add
    applied: tuple[Change, ...]
    # the composition against the list: "+X" is not in the list, "-X" is only there
    differences: tuple[str, ...]
    # set_aside, counted by year
    contradictions: Mapping[int, int]
    # rows (and corrections) since the first date held that the compositions do not follow
    set_aside: tuple[Change, ...] = ()
    # first build: the members that came in after its first date, says the list, by an entry the
    # page does not have: the compositions hold them from the first date
    undated: tuple[Listed, ...] = ()
    # published changes these dates no longer hold: moved to another date, or taken back
    withdrawn: tuple[Change, ...] = ()


@dataclass(frozen=True, order=True)
class _Row:
    """One entry or exit. ``source``: ``page``, ``review`` (a correction), ``rename`` (one side of a
    reviewed rename, applied as a whole from ``_Book.renames``) or ``taken`` (the same, when another
    company takes the ticker that very day: it only separates two entries of the ticker)."""

    effective: date
    kind: str
    symbol: str
    source: str = "page"

    @property
    def key(self) -> _Key:
        return self.effective, self.kind, self.symbol

    def shown(self, members: Set[str]) -> bool:
        return (self.symbol in members) == (self.kind == "add")


def _put(members: set[str], kind: str, symbol: str) -> None:
    (members.add if kind == "add" else members.discard)(symbol)


def _moves(before: Set[str], after: Set[str], day: date) -> set[_Key]:
    """The entries and exits between two compositions."""
    return {(day, "add", s) for s in after - before} | {(day, "remove", s) for s in before - after}


def _twin(key: _Key) -> _Key:
    """The opposite change of the same symbol on the same day."""
    return key[0], _OPPOSITE[key[1]], key[2]


def _rename(members: set[str], names: Mapping[str, str]) -> None:
    """The renames of one day, all at once: one may take the ticker another leaves (UA became UAA
    and UA.C became UA). One whose old symbol is not there, or whose new one is, does nothing."""
    moving = {old: new for old, new in names.items() if old in members}
    while stuck := [o for o, new in moving.items() if new in members and new not in moving]:
        for old in stuck:
            del moving[old]
    members.difference_update(moving)
    members.update(moving.values())


@lru_cache(maxsize=8)
def _session_days(mic: str, first_year: int, last_year: int) -> tuple[date, ...]:
    # whole years: every index and night of a run read the same calendar, slow to build
    cal = calendar(mic, date(first_year, 1, 1), date(last_year, 12, 31))
    return tuple(session.date() for session in cal.sessions)


class _Sessions:
    """Counts of the exchange's sessions. ``read``: the session at which the list was read."""

    def __init__(
        self, index_code: str, first: date, opened: date, read: date | None, lag: int, trust: int
    ) -> None:
        if lag < 0 or trust < 0:
            raise ValueError("lag_sessions and trust_sessions must not be negative")
        margin = timedelta(days=2 * (lag + 3 * trust) + 30)  # weekends and holidays included
        years = (min(first, read or first) - margin).year, (opened + margin).year
        self._days = _session_days(RULES[index_code].mic, *years)
        self._read, self._lag, self._trust = min(read or opened, opened), lag, trust
        if self._days[bisect_left(self._days, opened)] != opened:
            raise ValueError(f"{opened} is not a session")

    def late(self, day: date) -> bool:
        """``day`` (its next session when it is not one) was one of the last ``lag`` sessions when
        the list was read, or was still to come."""
        return bisect_right(self._days, self._read) - bisect_left(self._days, day) <= self._lag

    def recent(self, day: date, to: date) -> bool:
        """At most ``trust`` sessions after ``day``, up to ``to`` included."""
        return bisect_right(self._days, to) - bisect_right(self._days, day) <= self._trust

    def near(self, a: date, b: date) -> bool:
        """At most ``lag`` sessions apart."""
        return abs(bisect_right(self._days, a) - bisect_right(self._days, b)) <= self._lag

    def same_change(self, a: date, b: date) -> bool:
        """At most ``trust`` sessions apart: two dates the page may give for one change."""
        return self.recent(min(a, b), max(a, b))

    def seen(self, day: date) -> bool:
        """The list was read on ``day`` or later: it may say something about that day."""
        return day <= self._read


class _Book:
    """What is followed for one index at ``opened``, from ``first``, the first date held.
    ``published``: the changes between the published compositions, the last one of ``newest``."""

    def __init__(
        self,
        rule: IndexPages,
        changes: Iterable[Change],
        corrections: Iterable[Correction],
        listed: Sequence[Listed],
        sessions: _Sessions,
        first: date,
        opened: date,
        *,
        previous: Sequence[Listed] = (),
        published: Set[_Key] = frozenset(),
        newest: date | None = None,
    ) -> None:
        self.sessions, self.first, self.opened = sessions, first, opened
        self._names = {(c.effective, c.kind, c.symbol): c.name for c in changes}
        self._members = {m.symbol: m.name for m in (*previous, *listed)}
        mine = [c for c in corrections if c.index_code == rule.index_code]
        self.renames: dict[date, dict[str, str]] = defaultdict(dict)
        for c in mine:
            if c.action == "rename":
                self.renames[c.effective][c.symbol] = c.new_symbol
        review = {(c.effective, c.action, c.symbol) for c in mine if c.action in _OPPOSITE}
        ignored = {(c.effective, c.action[7:], c.symbol) for c in mine if c.action in _IGNORE}
        sides = {
            key
            for day, names in self.renames.items()
            for old, new in names.items()
            for key in ((day, "remove", old), (day, "add", new))
        }
        page = self._names.keys() - ignored - review - sides
        # a row for a ticker renamed that very day: the review of the rename covers it
        review |= {key for key in page if _twin(key) in sides}
        page -= review
        self._sides = sides
        self._taken = [
            _Row(*key, "taken")
            for key in sides
            if key[1] == "remove" and _twin(key) in review and key[0] <= opened
        ]
        # a symbol in and out on one day: a correction says which, else it stays what it was
        rows = [_Row(*key) for key in page if _twin(key) not in page | review]
        rows += [_Row(*key, "review") for key in review if _twin(key) not in review]
        rows += [_Row(*key, "rename") for key in sides if _twin(key) not in sides | review]
        rows.sort()
        self.announced: dict[str, list[_Row]] = defaultdict(list)
        for row in rows:
            if row.effective > opened:
                self.announced[row.symbol].append(row)
        rows = [row for row in rows if row.effective <= opened]
        self.published = published - ignored - {_twin(key) for key in review}
        members = {m.symbol for m in listed}
        # one withdrawn, the change before it is the last of its symbol, to look at in its turn
        while gone := self._withdrawn(rows, members, newest or opened):
            self.published -= gone
        self.rows: list[_Row] = []  # one per entry or exit
        self.doubles: list[_Row] = []  # the other dates given for them
        self._one_date_each(rows)
        self.on: dict[date, list[_Row]] = defaultdict(list)
        for row in self.rows:
            self.on[row.effective].append(row)
        self.last = {row.symbol: row for row in sorted(self.rows)}
        dated = {*self.on, *self.renames, *(row.effective for row in self.doubles)}
        self.days = {day for day in dated if first <= day <= opened}

    def _runs(self, rows: Iterable[_Row]) -> dict[str, list[tuple[str, list[tuple]]]]:
        """Along the changes of each symbol, published ones included, the runs of entries without
        an exit between them, or the reverse: one change, dated once or several times. A run is
        its kind and its dates, each with the row that gives it, None for a published one."""
        lines: dict[str, list[tuple]] = defaultdict(list)
        for day, kind, symbol in self.published:
            lines[symbol].append((day, 0, kind, None))
        for row in rows:
            lines[row.symbol].append((row.effective, 1, row.kind, row))
        for row in self._taken:  # before the entry of that day
            lines[row.symbol].append((row.effective, -1, row.kind, row))
        runs = {}
        for symbol, line in lines.items():
            line.sort(key=itemgetter(0, 1))
            # what precedes the first date is not replayed: it replaces nothing after it
            grouped = groupby(line, key=lambda e: (e[2], e[0] >= self.first))
            runs[symbol] = [
                (kind, [(d, row) for d, _, _, row in run]) for (kind, _), run in grouped
            ]
        return runs

    def _withdrawn(self, rows: Iterable[_Row], members: Set[str], newest: date) -> set[_Key]:
        """The published changes without a row, not old, that the page dates otherwise or that
        the list does not show either. A reviewed one is given back by its correction."""
        rowless = {
            key
            for key in self.published - self._names.keys()
            if self.sessions.recent(key[0], self.opened)
        }
        if not rowless:
            return set()
        moved: set[_Key] = set()
        denied: set[_Key] = set()
        for symbol, runs in self._runs(rows).items():
            for kind, run in runs:
                keys = {(day, kind, symbol) for day, row in run if row is None} & rowless
                if not keys:
                    continue
                dates = [
                    row.effective
                    for _, row in run
                    if row and row.source == "page" and self.sessions.recent(row.effective, newest)
                ]
                last = run is runs[-1][1]
                coming = self.announced[symbol][0] if last and symbol in self.announced else None
                if coming and coming.kind == kind:
                    dates.append(coming.effective)
                for key in keys:
                    if any(self.sessions.same_change(key[0], day) for day in dates[-1:]):
                        moved.add(key)
                    elif (
                        last  # else the list shows a later change, and nothing about this one
                        and self.sessions.seen(key[0])
                        and (symbol in members) != (kind == "add")
                    ):
                        denied.add(key)
        # One out and one in are one change, a rename or a replacement: both go or none does. Else
        # a company renamed days before it leaves would be there under its two tickers.
        for left in (rowless, rowless - moved):
            for day in {day for day, *_ in moved | denied}:
                pair = {key for key in left if key[0] == day}
                if sorted(kind for _, kind, _ in pair) == ["add", "remove"]:
                    if not pair <= moved | denied:
                        moved, denied = moved - pair, denied - pair
        return moved | denied

    def _one_date_each(self, rows: Iterable[_Row]) -> None:
        """Fills ``rows`` and ``doubles``: one date for each entry and each exit."""
        for symbol, runs in self._runs(rows).items():
            for kind, run in runs:
                given = [row for *_, row in run if row is not None]
                renamed = [row for row in given if row.source in ("rename", "taken")]
                reviewed = [row for row in given if row.source == "review"]
                dates = reviewed or [
                    row
                    for row in given
                    if row.source == "page" and not self._dated_by(row.key, renamed)
                ]
                self.rows += [row for row in renamed if row.source == "rename"] + dates[-1:]
                self.doubles += dates[:-1]
                # A reviewed date replaces the others, published or not; that of a rename those
                # close to it only: the symbol may come and go for itself at another time.
                self.published -= {
                    key
                    for key in ((day, kind, symbol) for day, *_ in run)
                    if (reviewed and key != reviewed[-1].key) or self._dated_by(key, renamed)
                }
        # what we saw in the list ourselves goes even when a second rename came in between
        renamed = [row for row in self.rows if row.source == "rename"]
        self.published = {
            key for key in self.published if key in self._names or not self._dated_by(key, renamed)
        }

    def _dated_by(self, key: _Key, renamed: Iterable[_Row]) -> bool:
        """A reviewed rename close to ``key`` is the same change, at its true date."""
        return any(
            row.key[1:] == key[1:] and row.key != key and self.sessions.near(row.effective, key[0])
            for row in renamed
            if row.effective >= self.first
        )

    def tolerated(self, symbol: str, listed: bool) -> str | None:
        """Why the list may say ``listed`` of a symbol when the composition says the opposite."""
        last = self.last.get(symbol)
        if last and (last.kind == "add") != listed and self.sessions.late(last.effective):
            return "list_late"
        for row in self.announced.get(symbol, ()):
            if (row.kind == "add") == listed and self.sessions.recent(self.opened, row.effective):
                return "list_early"
        return None

    def not_followed(self, held: Mapping[date, frozenset[str]]) -> list[_Row]:
        """The rows since the first date that ``held``, which has every date with one, does not
        show as a change of that day (as a fact on the first date)."""
        before = {day: held[last] for last, day in pairwise(sorted(held))}
        return sorted(
            row
            for row in (*self.rows, *self.doubles)
            if row.effective >= self.first
            and not (
                row.shown(held[row.effective])
                and (
                    row.effective == self.first
                    or _twin(row.key) in self._sides
                    or not row.shown(before[row.effective])
                )
            )
        )

    def undated(self, listed: Iterable[Listed]) -> tuple[list[Listed], int]:
        """The members the list dates after ``first`` without an entry in the page, and how many
        it dates after ``first``."""
        entries = defaultdict(list)
        for row in (*self.rows, *self.doubles):
            if row.kind == "add":
                entries[row.symbol].append(row.effective)
        dated = [m for m in listed if m.added and self.first < m.added <= self.opened]
        return [
            m
            for m in dated
            if not any(d >= self.first or self.sessions.near(d, m.added) for d in entries[m.symbol])
        ], len(dated)

    def unsettled(self, aside: Sequence[_Row], moves: Iterable[_Key], newest: date) -> bool:
        """A page row not followed is a doubt about today, not a detail of the past: it is recent
        and is not another date for a change that is followed."""
        known = {*moves, *(row.key for row in {*self.rows, *self.doubles} - {*aside})}
        return any(
            row.source == "page"
            and self.sessions.recent(row.effective, newest)
            and not any(
                key[1:] == row.key[1:] and self.sessions.near(key[0], row.effective)
                for key in known
            )
            for row in aside
        )

    def named(self, keys: Iterable[_Key]) -> tuple[Change, ...]:
        """The changes with the page's names, else the list's."""
        return tuple(
            Change(*key, self._names.get(key) or self._members.get(key[2], ""))
            for key in sorted(keys)
        )


def _outcome(
    book: _Book,
    status: str,
    expected: Set[str],
    listed: Sequence[Listed],
    aside: Iterable[_Row],
    held: Mapping[date, frozenset[str]] | None = None,
    applied: Iterable[_Key] = (),
    undated: Iterable[Listed] = (),
    withdrawn: Iterable[_Key] = (),
) -> Outcome:
    symbols = {m.symbol for m in listed}
    set_aside = book.named({row.key for row in aside})
    return Outcome(
        status=status,
        compositions=dict(sorted((held or {}).items())),
        applied=book.named(applied),
        differences=tuple(
            [f"+{s}" for s in sorted(expected - symbols)]
            + [f"-{s}" for s in sorted(symbols - expected)]
        ),
        contradictions=dict(Counter(c.effective.year for c in set_aside)),
        set_aside=set_aside,
        undated=tuple(undated),
        withdrawn=book.named(withdrawn),
    )


def _plausible(rule: IndexPages, members: Iterable[str], *lists: Iterable[Listed]) -> bool:
    """The size is within the bounds of the list, share classes of one company counted once."""
    company = {m.symbol: m.cik for known in lists for m in known if m.cik}
    return rule.low <= len({company.get(s, s) for s in members}) <= rule.high


def _tolerance(reasons: Set[str]) -> str:
    return next((s for s in ("list_late", "list_early") if s in reasons), "good")


# --- the two runs ---------------------------------------------------------------------------------


def first_build(
    rule: IndexPages,
    listed: Sequence[Listed],
    changes: Sequence[Change],
    corrections: Sequence[Correction],
    *,
    since: date,
    opened: date,
    lag_sessions: int,
    list_read: date | None = None,
    trust_sessions: int = TRUST_SESSIONS,
    max_undated: float = MAX_UNDATED,
    max_contradictions: float | None = None,
) -> Outcome:
    """The compositions at ``since`` and at every later date with a change, walking back from
    today's list. ``opened`` is the last session whose opening is not after the run's clock;
    ``list_read`` the same for the time the list was read, when it is an archived one: it cannot
    be late on what happened since. ``max_contradictions``: that of the index by default.

    A change that does not fit is counted and changes nothing, the list being right about today.
    When the change is recent (``trust_sessions`` before the newest date), reviewed, or shown by
    the list while dated far ahead, which of the two is right is not known: a conflict."""
    if since > opened:
        raise ValueError(f"the first date, {since}, is after the last session opened, {opened}")
    if max_contradictions is None:
        max_contradictions = MAX_CONTRADICTIONS[rule.index_code]
    limits = lag_sessions, trust_sessions
    sessions = _Sessions(rule.index_code, since, opened, list_read, *limits)
    book = _Book(rule, changes, corrections, listed, sessions, since, opened)
    days = sorted(book.days | {since})

    members, reasons, doubtful = {m.symbol for m in listed}, set(), False
    for symbol in {*book.last, *book.announced}:
        last, coming = book.last.get(symbol), book.announced.get(symbol, ())
        inside = last.kind == "add" if last else coming[0].kind == "remove"
        shown = symbol in members
        if inside == shown:
            continue
        if reason := book.tolerated(symbol, shown):
            reasons.add(reason)
            _put(members, "add" if inside else "remove", symbol)
        elif any((row.kind == "add") == shown for row in coming):
            doubtful = True
        else:
            doubtful |= sessions.recent(last.effective, days[-1])

    state, held = set(members), {}
    for day in reversed(days[1:]):
        held[day] = frozenset(state)
        for row in book.on.get(day, ()):
            if row.source != "rename":
                _put(state, _OPPOSITE[row.kind], row.symbol)
        _rename(state, {new: old for old, new in book.renames.get(day, {}).items()})
    held = {since: frozenset(state)} | dict(sorted(held.items()))

    aside = book.not_followed(held)
    moves = {move for last, day in pairwise(held) for move in _moves(held[last], held[day], day)}
    undated, dated = book.undated(listed)
    given = sum(row.effective >= since for row in (*book.rows, *book.doubles))
    if (
        not _plausible(rule, members, listed)
        or since < min((c.effective for c in changes), default=opened)
        or len(undated) > max_undated * dated
        or len(aside) > max_contradictions * given
    ):
        return _outcome(book, "refused", members, listed, aside, undated=undated)
    unfit = any(row.source != "page" for row in {*aside} - {*book.doubles})
    if doubtful or unfit or book.unsettled(aside, moves, days[-1]):
        return _outcome(book, "conflict", members, listed, aside, undated=undated)
    moves |= {row.key for row in book.rows if row.effective == since and row not in aside}
    return _outcome(book, _tolerance(reasons), members, listed, aside, held, moves, undated)


def advance(
    rule: IndexPages,
    listed: Sequence[Listed],
    changes: Sequence[Change],
    corrections: Sequence[Correction],
    *,
    published: Mapping[date, frozenset[str]],
    opened: date,
    lag_sessions: int,
    max_unexplained: int = 3,
    previous: Sequence[Listed] = (),
    same_company: Callable[[str, str], bool] = lambda a, b: False,
    list_read: date | None = None,
    trust_sessions: int = TRUST_SESSIONS,
) -> Outcome:
    """The dates to add to ``published`` (every composition of the index so far) or to restate.
    ``opened`` and ``list_read`` as in ``first_build``.

    ``previous`` is the list of the last run that was not a conflict: with ``listed``, it says by
    the CIK that one symbol out and one in are a rename, then dated ``opened``. Where a CIK is
    missing ``same_company(old, new)`` is asked. A change before the first published date is never
    replayed, and a reviewed rename of a history that has the new symbol from the start is only
    counted: both need a new first build."""
    if not published:
        raise ValueError("no published composition to start from: first_build")
    dates = sorted(published)
    first, newest = dates[0], dates[-1]
    if newest > opened:
        raise ValueError(f"a composition of {newest} is published, after the session {opened}")
    limits = lag_sessions, trust_sessions
    sessions = _Sessions(rule.index_code, newest, opened, list_read, *limits)
    turns = {day: _moves(published[last], published[day], day) for last, day in pairwise(dates)}
    every_turn = {move for moves in turns.values() for move in moves}
    book = _Book(
        rule,
        changes,
        corrections,
        listed,
        sessions,
        first,
        opened,
        previous=previous,
        published=every_turn,
        newest=newest,
    )

    state, timeline = set(published[first]), {}
    for day in sorted(book.days | published.keys()):
        _rename(state, book.renames.get(day, {}))
        for _, kind, symbol in turns.get(day, set()) & book.published:
            _put(state, kind, symbol)
        for row in book.on.get(day, ()):
            if row.source == "review" or (row.source == "page" and sessions.recent(day, newest)):
                _put(state, row.kind, row.symbol)
        timeline[day] = frozenset(state)

    moves = {
        m for last, day in pairwise(timeline) for m in _moves(timeline[last], timeline[day], day)
    }
    applied = moves - every_turn | _moves(published[first], timeline[first], first)
    changed = {day for day, *_ in moves}
    held = {
        day: members
        for day, members in timeline.items()
        if (members != published[day] if day in published else day in changed)
    }

    aside = book.not_followed(timeline)
    unsettled = book.unsettled(aside, moves, newest)
    expected, symbols = set(state), {m.symbol for m in listed}
    reasons = {s: book.tolerated(s, s in symbols) for s in expected ^ symbols}
    unexplained = {s for s, reason in reasons.items() if reason is None}
    if len(unexplained) > max_unexplained or not _plausible(rule, expected, previous, listed):
        return _outcome(book, "refused", expected, listed, aside)
    status = _tolerance({reason for reason in reasons.values() if reason})
    if unexplained and not unsettled:
        gone, came = sorted(unexplained & expected), sorted(unexplained - expected)
        if len(gone) == len(came) == 1 and _renamed(
            *gone, *came, book, previous, listed, same_company
        ):
            status, unexplained = "renamed", set()
            expected = expected - {*gone} | {*came}
            held[opened] = frozenset(expected)
            applied |= {(opened, "remove", *gone), (opened, "add", *came)}
    if unexplained or unsettled:
        return _outcome(book, "conflict", expected, listed, aside)
    withdrawn = every_turn - moves
    return _outcome(book, status, expected, listed, aside, held, applied, (), withdrawn)


def _renamed(
    old: str,
    new: str,
    book: _Book,
    previous: Iterable[Listed],
    listed: Iterable[Listed],
    same_company: Callable[[str, str], bool],
) -> bool:
    """``old`` is now ``new``: the same CIK, or the same company for the daily source where a CIK
    is missing. Never against a review that says the opposite."""
    if any(names.get(new) == old for names in book.renames.values()):
        return False
    before = next((m.cik for m in previous if m.symbol == old), None)
    after = next((m.cik for m in listed if m.symbol == new), None)
    if before and after:
        return before == after
    return bool(same_company(old, new))
