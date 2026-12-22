"""The contract rows of the compositions: what the store lacks, and since when it is known (no I/O).

``index_snapshots`` gets one full composition per date held, ``index_changes`` the entries and
exits between two dates. Both come from one timeline, the published compositions with the new
ones over them, and are compared with what is published: the same night twice lands nothing.

Dates of knowledge: what a past run read never changes
- A change is known at the opening of its effective session in two cases only (``known_for``): in
  the history of the first build, which assumes that each change was public before the opening of
  its day; and in the first night after that opening, when a page had it before.
- Everything else is known at the clock of the run that lands it, ``fetched_at``: a change read
  late, or held up by a conflict or by nights without a run, although an earlier run read it.
- A published date that changes is restated in full, with an ``is_member`` false row for each
  member it loses (readers take the latest row of each symbol). A new date between two published
  ones is a restatement too: until then the store said that nothing had happened that day.
- A composition is not known before the one it is built on: when a late row restates the past,
  the change announced for today lands in a composition that also holds the late one.
- ``fetched_at`` must come after everything published for the index: with an older time the
  publisher refuses the batch, or the replaced rows stay the latest. The time of an archived page
  is not the clock of the run.

A published change is retired (``is_active`` false) when the timeline no longer holds it, moved or
taken back. A row that disappears from a page retires nothing by itself: only a composition does.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Set
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache
from itertools import pairwise
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.contracts.base import Contract
from open_data_store.contracts.standard.market import INDEX_CHANGES, INDEX_SNAPSHOTS
from open_data_store.market.asof import latest

from market_data._calendars import calendar, ex_date_open
from market_data.compositions.pages import SOURCE

__all__ = ["Known", "change_rows", "known_for", "published_compositions", "snapshot_rows"]


@dataclass(frozen=True)
class Known:
    """A date of knowledge, as the contracts write it: ``known_at``, its kind and its basis."""

    at: datetime
    kind: str
    basis: str


_OPENING = ("published", "effective_date")
_FETCH = ("collected", "fetch_time")
_Key = tuple[date, str, str]  # effective date, kind, symbol


def _utc(name: str, value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


# --- dates of knowledge ---------------------------------------------------------------------------


@lru_cache(maxsize=16)
def _decade(mic: str, start: int):
    # a history asks for hundreds of dates; the margins hold the sessions around 1 January
    return calendar(mic, date(start - 1, 12, 1), date(start + 10, 1, 31))


def _opening(mic: str, day: date) -> datetime:
    """The opening of the session of ``day``, or of the next one when it is not a session."""
    return ex_date_open(_decade(mic, day.year // 10 * 10), mic, day)


def known_for(
    effective: date,
    *,
    first_fetch: datetime,
    first_seen: datetime,
    now: datetime,
    last_run: datetime | None = None,
    mic: str = "XNYS",
) -> Known:
    """When the changes in force on ``effective`` became known, for the run that lands them and
    whose clock is ``now``: at the opening of that session, or at ``now``. The opening when

    - they are history: the first page read had them, the session had opened by then, and no run
      came after that page;
    - or this run is the first night after it: a page had them before the opening, which is less
      than a day old and later than ``last_run``.

    Else ``now``, never the older ``first_seen``: a night in between, blocked or without a run, had
    a store without them. (Friday's change was not there on Saturday; a run on Sunday must not
    date it on Friday, although no other session has opened.)

    ``first_fetch``: the fetch the history was built from, that of the first build, this run's
    while nothing is published. ``first_seen``: the fetch of the first page that has the changes,
    the latest of these times when the date has several; ``now`` for what no page says (a
    correction, a rename seen in the list, a weekly snapshot). ``last_run``: the clock of the run
    before this one, whatever it landed, blocked included. Left out (not known, or a history built
    again from an earlier date), only history gets its opening.

    An opening after ``now`` is a ``ValueError``: the publisher would refuse the whole batch."""
    first_fetch, first_seen = _utc("first_fetch", first_fetch), _utc("first_seen", first_seen)
    now, opening = _utc("now", now), _opening(mic, effective)
    if max(opening, first_seen) > now:
        raise ValueError(
            f"index changes of {effective}: in force at {opening.isoformat()} and read at "
            f"{first_seen.isoformat()}, not both before the run's clock, {now.isoformat()}"
        )
    before = _utc("last_run", last_run) if last_run else None
    history = max(first_seen, opening) <= first_fetch and not (before and before >= first_fetch)
    first_night = now < opening + timedelta(days=1) and before is not None and before < opening
    if history or (first_seen <= opening and first_night):
        return Known(opening, *_OPENING)
    return Known(now, *_FETCH)


# --- what is published ----------------------------------------------------------------------------


def _ours(
    published: pa.Table | None, contract: Contract, index_code: str, columns: Iterable[str]
) -> list[dict[str, Any]]:
    """The latest rows of the index that this package published, ``columns`` and dates only."""
    if published is None or not published.num_rows:
        return []
    mine = pc.and_(
        pc.equal(published["source_code"], SOURCE), pc.equal(published["index_code"], index_code)
    )
    if "snapshot_source_code" in contract.natural_key:
        mine = pc.and_(mine, pc.equal(published["snapshot_source_code"], SOURCE))
    rows = latest(published.filter(mine), contract.natural_key)
    names = ["valid_date", "source_symbol", *columns, "known_at"]
    return rows.select(names).to_pylist()


@dataclass
class _Held:
    """One published composition; ``known_at``: the latest among its rows, those of the members it
    has lost included."""

    members: set[str]
    known_at: datetime


def _held(snapshots: pa.Table | None, index_code: str) -> dict[date, _Held]:
    out: dict[date, _Held] = {}
    for row in _ours(snapshots, INDEX_SNAPSHOTS, index_code, ("is_member",)):
        held = out.setdefault(row["valid_date"], _Held(set(), row["known_at"]))
        held.known_at = max(held.known_at, row["known_at"])
        if row["is_member"]:
            held.members.add(row["source_symbol"])
    return dict(sorted(out.items()))


def published_compositions(snapshots: pa.Table, index_code: str) -> dict[date, frozenset[str]]:
    """The compositions of the index from this package in ``snapshots`` (``index_snapshots`` rows,
    any source and vintage; the latest row of each symbol counts), oldest first."""
    return {day: frozenset(h.members) for day, h in _held(snapshots, index_code).items()}


# --- the timeline ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Step:
    """One date of the timeline."""

    day: date
    members: Set[str]
    known: Known | None = None  # None: published as it is, nothing to land
    announced: Known | None = None  # what ``known`` says of its own changes; None: not asked
    replaced: Set[str] = frozenset()  # the published members, when they differ


def _restated(fetched_at: datetime, published: Iterable[datetime]) -> Callable[[], Known]:
    """The date of knowledge of a restatement, checked when there is one."""
    at = _utc("fetched_at", fetched_at)
    newest = max(published, default=None)

    def known() -> Known:
        if newest is not None and newest >= at:
            raise ValueError(
                f"fetched_at, {at.isoformat()}, is not after the newest published row of the "
                f"index, known at {newest.isoformat()}: a restatement needs the run's clock"
            )
        return Known(at, *_FETCH)

    return known


def _timeline(
    index_code: str,
    compositions: Mapping[date, Set[str]],
    published: pa.Table | None,
    known: Callable[[date], Known],
    fetched_at: datetime,
    whole: bool,
) -> list[_Step]:
    """The published compositions with ``compositions`` over them, oldest first."""
    if empty := [day.isoformat() for day, members in compositions.items() if not members]:
        # no row can say it: the date would be lost and the composition before it stay in force
        raise ValueError(f"{index_code}: a composition without member on {', '.join(empty)}")
    have = _held(published, index_code)
    restated = _restated(fetched_at, (held.known_at for held in have.values()))
    given = dict(compositions)
    if whole:
        for day in have.keys() - given.keys():
            if before := [d for d in compositions if d < day]:
                given[day] = compositions[max(before)]

    steps: list[_Step] = []
    base: datetime | None = None  # when the composition before is known
    for day in sorted(have.keys() | given.keys()):
        old = have.get(day)
        if old and given.get(day, old.members) == old.members:
            steps.append(_Step(day, old.members))
            base = old.known_at
            continue
        if old or (have and min(have) < day < max(have)):
            step = _Step(day, given[day], restated(), replaced=old.members if old else frozenset())
        else:
            own = known(day)
            if own.at > _utc("fetched_at", fetched_at):
                raise ValueError(
                    f"{index_code} {day}: known at {own.at.isoformat()}, after the run's clock, "
                    f"fetched_at {fetched_at.isoformat()}"
                )
            late = base is not None and base > own.at
            step = _Step(day, given[day], restated() if late else own, own)
        steps.append(step)
        base = step.known.at
    return steps


# --- the rows -------------------------------------------------------------------------------------


def _table(contract: Contract, rows: list[dict[str, Any]], index_code: str) -> pa.Table:
    fixed = {"index_code": index_code, "source_code": SOURCE, "source_doc_id": None}
    return pa.Table.from_pylist([fixed | row for row in rows], schema=contract.schema)


def _stamp(day: date, known: Known) -> dict[str, Any]:
    return {
        "valid_date": day,
        "known_at": known.at,
        "known_at_kind": known.kind,
        "known_at_basis": known.basis,
    }


def snapshot_rows(
    index_code: str,
    compositions: Mapping[date, frozenset[str]],
    published: pa.Table | None,
    *,
    known: Callable[[date], Known],
    fetched_at: datetime,
    whole: bool = False,
) -> pa.Table:
    """The ``index_snapshots`` rows that bring the store to ``compositions`` (``Outcome``'s).

    ``published``: the ``index_snapshots`` rows of the store, any source; a date equal there gives
    nothing. ``fetched_at``: the clock of the run, the ``now`` of ``known_for``. ``known`` is asked
    for the dates that are neither published nor between two published ones; the others are known
    at ``fetched_at`` (module docstring).

    ``whole``: ``compositions`` is a history built again (``first_build``), which gives the dates
    with a change only. The other published dates since its first one, those of the weekly
    snapshots above all, are then compared with the composition in force. Without it a published
    date that is not given is one that does not change, as ``advance`` means it."""
    return _table(
        INDEX_SNAPSHOTS,
        [
            {
                "source_symbol": symbol,
                "snapshot_size": len(step.members),
                "weight": None,
                "is_member": symbol in step.members,
                **_stamp(step.day, step.known),
            }
            for step in _timeline(index_code, compositions, published, known, fetched_at, whole)
            if step.known
            for symbol in sorted(step.members | step.replaced)
        ],
        index_code,
    )


def change_rows(
    index_code: str,
    compositions: Mapping[date, frozenset[str]],
    published: pa.Table | None,
    published_changes: pa.Table | None,
    *,
    known: Callable[[date], Known],
    fetched_at: datetime,
    whole: bool = False,
) -> pa.Table:
    """The ``index_changes`` rows that make the store say the entries and exits of the timeline.

    ``published_changes``: the ``index_changes`` rows of the store, any source; the other
    arguments are those of ``snapshot_rows``, both read before either is landed (else a change
    loses its opening for ``fetched_at``, like one whose batch was lost). A symbol present at a
    date and absent at the one before is an ``add``, the reverse a ``remove``; the first date gives
    nothing.

    A change that is missing lands, a retired one that is back is restated, and a published one
    that the timeline no longer holds is retired. One dated on the first date or before stays:
    the timeline does not say what it was before."""
    have = {
        (row["valid_date"], row["change"], row["source_symbol"]): row
        for row in _ours(published_changes, INDEX_CHANGES, index_code, ("change", "is_active"))
    }
    restated = _restated(fetched_at, (row["known_at"] for row in have.values()))
    steps = _timeline(index_code, compositions, published, known, fetched_at, whole)
    moves: dict[_Key, Known | None] = {}
    for before, step in pairwise(steps):
        moves |= {(step.day, "add", s): step.announced for s in step.members - before.members}
        moves |= {(step.day, "remove", s): step.announced for s in before.members - step.members}

    rows = [
        (key, True, announced if announced and key not in have else restated())
        for key, announced in moves.items()
        if key not in have or not have[key]["is_active"]
    ]
    rows += [
        (key, False, restated())
        for key in have.keys() - moves.keys()
        if have[key]["is_active"] and steps and key[0] > steps[0].day
    ]
    return _table(
        INDEX_CHANGES,
        [
            {
                "snapshot_source_code": SOURCE,
                "source_symbol": symbol,
                "change": kind,
                "reason": None,
                "reference": None,
                "evidence_source": SOURCE,
                "is_active": is_active,
                **_stamp(day, stamp),
            }
            for (day, kind, symbol), is_active, stamp in sorted(rows, key=lambda row: row[0])
        ],
        index_code,
    )
