"""The contract rows of the compositions: what the store lacks, and since when it is known (no I/O).

``index_snapshots`` gets one full composition per date held, ``index_changes`` the entries and
exits between two dates. Both come from one timeline, the published compositions with the new
ones over them, and are compared with what is published: the same night twice lands nothing.

Dates of knowledge
- A change is known at the opening of its effective session when it was read before, or when it
  is on the first page read (``known_for``): the rebuilt history assumes that each change was
  public before the opening of its day. Else at the time of its first reading.
- A published date that changes is restated in full at ``fetched_at``, with an ``is_member``
  false row for each member it loses (readers take the latest row of each symbol). So is a new
  date between two published ones: until then the store said that nothing had happened that day.
- A composition is not known before the one it is built on: when a late row restates the past,
  the change announced for today lands in a composition that also holds the late one.
- ``fetched_at`` must come after everything published for the index: with an older time the
  publisher refuses the batch, or the replaced rows stay the latest. It is the clock of the run
  when the pages come from the archive.

A published change is retired (``is_active`` false) when the timeline no longer holds it, moved or
taken back. A row that disappears from a page retires nothing by itself: only a composition does.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Set
from dataclasses import dataclass
from datetime import UTC, date, datetime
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
    mic: str = "XNYS",
) -> Known:
    """When the changes in force on ``effective`` became known: at the opening of that session, or
    at ``first_seen`` when they were first read after it.

    ``first_seen``: the fetch of the first page that has them, the latest of these times when the
    date has several changes; the run's clock for what no page says (a correction, a rename seen
    in the list, a weekly snapshot). ``first_fetch``: the fetch the history was built from, that
    of the first build: what it already had is history, known at its opening whatever its date.
    A row the first page did not have is late even when it is dated before it.

    A result after ``now``, the run's clock, is a ``ValueError``: the publisher would refuse the
    whole batch."""
    first_fetch, first_seen = _utc("first_fetch", first_fetch), _utc("first_seen", first_seen)
    now, opening = _utc("now", now), _opening(mic, effective)
    on_time = first_seen <= max(first_fetch, opening)
    known = Known(opening, *_OPENING) if on_time else Known(first_seen, *_FETCH)
    if known.at > now:
        raise ValueError(
            f"index changes of {effective}: known at {known.at.isoformat()}, after the run's "
            f"clock, {now.isoformat()}"
        )
    return known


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
    """One published composition; ``known``: the latest date of knowledge among its rows."""

    members: set[str]
    known: Known


def _held(snapshots: pa.Table | None, index_code: str) -> dict[date, _Held]:
    out: dict[date, _Held] = {}
    columns = ("is_member", "known_at_kind", "known_at_basis")
    for row in _ours(snapshots, INDEX_SNAPSHOTS, index_code, columns):
        known = Known(row["known_at"], row["known_at_kind"], row["known_at_basis"])
        held = out.setdefault(row["valid_date"], _Held(set(), known))
        if row["is_member"]:
            held.members.add(row["source_symbol"])
        if known.at > held.known.at:
            held.known = known
    return dict(sorted(out.items()))


def published_compositions(snapshots: pa.Table, index_code: str) -> dict[date, frozenset[str]]:
    """The compositions of the index from this package in ``snapshots`` (``index_snapshots`` rows,
    any source and vintage; the latest row of each symbol counts), oldest first."""
    return {day: frozenset(h.members) for day, h in _held(snapshots, index_code).items()}


# --- the timeline ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Step:
    """One date of the timeline. ``replaced``: the published members, when they differ."""

    day: date
    members: Set[str]
    known: Known  # the composition
    moved: Known  # its entries and exits since the date before
    lands: bool
    replaced: Set[str] = frozenset()


def _later(known: Known, base: Known | None) -> Known:
    return base if base and base.at > known.at else known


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
    restated = _restated(fetched_at, (held.known.at for held in have.values()))
    given = dict(compositions)
    if whole:
        for day in have.keys() - given.keys():
            if before := [d for d in compositions if d < day]:
                given[day] = compositions[max(before)]

    steps: list[_Step] = []
    base: Known | None = None
    for day in sorted(have.keys() | given.keys()):
        old = have.get(day)
        if old and given.get(day, old.members) == old.members:
            step = _Step(day, old.members, old.known, _later(old.known, base), lands=False)
        elif old or (have and min(have) < day < max(have)):
            stamp = restated()
            replaced = old.members if old else frozenset()
            step = _Step(day, given[day], stamp, stamp, lands=True, replaced=replaced)
        else:
            stamp = known(day)
            step = _Step(day, given[day], _later(stamp, base), stamp, lands=True)
        steps.append(step)
        base = step.known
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
    nothing. ``known`` is asked for the dates that are neither published nor between two published
    ones; those are known at ``fetched_at`` (module docstring).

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
            if step.lands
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
    arguments are those of ``snapshot_rows``, whose rows may have been published in between. A
    symbol present at a date and absent at the one before is an ``add``, the reverse a
    ``remove``; the first date gives nothing.

    A change that is missing lands, a retired one that is back is restated, and a published one
    that the timeline no longer holds is retired. One dated on the first date or before stays:
    the timeline does not say what it was before."""
    have = {
        (row["valid_date"], row["change"], row["source_symbol"]): row
        for row in _ours(published_changes, INDEX_CHANGES, index_code, ("change", "is_active"))
    }
    restated = _restated(fetched_at, (row["known_at"] for row in have.values()))
    steps = _timeline(index_code, compositions, published, known, fetched_at, whole)
    moves: dict[_Key, Known] = {}
    for before, step in pairwise(steps):
        moves |= {(step.day, "add", s): step.moved for s in step.members - before.members}
        moves |= {(step.day, "remove", s): step.moved for s in before.members - step.members}

    rows = [
        (key, True, restated() if key in have else stamp)
        for key, stamp in moves.items()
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
