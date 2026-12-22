"""The contract rows of the compositions and their dates of knowledge (chantier 7, task 4).

``Lake`` is a real store (DuckDB catalogue): every batch goes through open-data-store's own writer
and publisher, at the clock of the run that lands it and with no tolerance for a later
``known_at``. ``Memory`` applies the same rules to tables, for the many invented histories.

The invented indices and their helpers are those of ``test_compositions_timeline`` (August 2026:
New York opens at 13:30 UTC; the run that judges a day has its clock at 03:30 UTC the day after)."""

import random
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from open_data_store.config import StoreConfig
from open_data_store.contracts.rules import conform
from open_data_store.contracts.standard.market import (
    INDEX_CHANGES,
    INDEX_SNAPSHOTS,
    INSTRUMENT_IDENTIFIERS,
)
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.market.asof import asof, latest
from open_data_store.market.membership import membership_intervals
from open_data_store.publisher import approve_contract, publish_pending
from open_data_store.reader import Store
from open_data_store.sources import discover_sources, sources_table
from open_data_store.writer.batch import write_batch
from test_compositions_timeline import (
    SMALL,
    SPX,
    aug,
    held,
    invented,
    members,
    night,
    real,
    same_history,
)
from test_compositions_timeline import rows as page_rows

from market_data.compositions.pages import Change
from market_data.compositions.rows import (
    Known,
    change_rows,
    known_for,
    published_compositions,
    snapshot_rows,
)
from market_data.compositions.timeline import Correction, first_build
from market_data.index_calendar import calendar_table

OPENING = ("published", "effective_date")
FETCH = ("collected", "fetch_time")
CONTRACTS = (INDEX_SNAPSHOTS, INDEX_CHANGES)
MICROSECOND = timedelta(microseconds=1)
FAR = datetime(2030, 1, 1, tzinfo=UTC)


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def clock(day: int) -> datetime:
    """The run that judges that day of August."""
    return utc("2026-08-01T03:30") + timedelta(days=day)


def opening(day: int) -> datetime:
    return datetime(2026, 8, day, 13, 30, tzinfo=UTC)


# --- dates of knowledge ---------------------------------------------------------------------------


FIRST = "2026-11-03T03:30"  # of a history built weeks before
BUILD = "2026-12-22T03:30"


@pytest.mark.parametrize(
    ("effective", "first_fetch", "first_seen", "last_run", "now", "at"),
    [
        # history: on the first page read, whatever its date, in the run that builds it
        ("2026-12-21", BUILD, BUILD, None, BUILD, "2026-12-21T14:30"),
        ("2016-06-20", BUILD, BUILD, None, "2026-12-22T03:31", "2016-06-20T13:30"),
        ("2016-06-20", BUILD, BUILD, "2026-12-21T03:30", BUILD, "2016-06-20T13:30"),  # was blocked
        # not in the runs after it (a row left out of the first build, given back since)
        ("2026-12-21", BUILD, BUILD, BUILD, "2026-12-23T03:30", None),
        ("2026-12-21", BUILD, BUILD, "2026-12-22T03:31", "2026-12-23T03:30", None),
        # on the first page, but still to come then, and the run before is not known
        ("2026-12-21", "2026-12-15T03:30", "2026-12-15T03:30", None, BUILD, None),
        # late and older than the first page read, which did not have it
        ("2026-12-14", "2026-12-16T03:30", "2026-12-17T03:30", None, "2026-12-17T03:31", None),
        # the first night after the opening: read before it, or at that instant
        ("2026-12-21", FIRST, "2026-12-15T03:30", "2026-12-19T03:30", BUILD, "2026-12-21T14:30"),
        ("2026-12-21", FIRST, "2026-12-21T14:30", "2026-12-21T03:30", BUILD, "2026-12-21T14:30"),
        ("2026-12-21", FIRST, "2026-12-15T03:30", "2026-12-21T14:29", BUILD, "2026-12-21T14:30"),
        # read an hour after the opening
        ("2026-12-21", FIRST, "2026-12-21T15:30", "2026-12-21T03:30", BUILD, None),
        # another run came since the opening, or it is not known
        ("2026-12-21", FIRST, "2026-12-15T03:30", "2026-12-21T14:30", BUILD, None),
        ("2026-12-21", FIRST, "2026-12-15T03:30", "2026-12-21T22:00", BUILD, None),
        ("2026-12-21", FIRST, "2026-12-15T03:30", None, BUILD, None),
        # Friday's change, a run blocked on Saturday, the next one on Sunday
        ("2026-12-18", FIRST, "2026-12-15T03:30", "2026-12-19T03:30", "2026-12-20T03:30", None),
        # a day has passed since the opening: a night had no run
        ("2026-12-21", FIRST, "2026-12-15T03:30", "2026-12-21T03:30", "2026-12-22T14:30", None),
        ("2026-12-21", FIRST, "2026-12-15T03:30", "2026-12-21T03:30", "2026-12-23T03:30", None),
        # also on a weekend, although the next session has not opened
        ("2026-12-18", FIRST, "2026-12-15T03:30", "2026-12-18T03:30", "2026-12-20T03:30", None),
        # no session that day: the next one
        (
            "2026-12-25",
            FIRST,
            "2026-12-15T03:30",
            "2026-12-28T03:30",
            "2026-12-29T03:30",
            "2026-12-28T14:30",
        ),
        ("2015-01-01", BUILD, BUILD, None, BUILD, "2015-01-02T14:30"),
        ("2020-01-01", BUILD, BUILD, None, BUILD, "2020-01-02T14:30"),
    ],
)
def test_known_for(effective, first_fetch, first_seen, last_run, now, at):
    """``at``: the opening; None: the clock of the run."""
    got = known_for(
        date.fromisoformat(effective),
        first_fetch=utc(first_fetch),
        first_seen=utc(first_seen),
        last_run=last_run and utc(last_run),
        now=utc(now),
    )
    assert got == (Known(utc(at), *OPENING) if at else Known(utc(now), *FETCH))
    assert got.at.utcoffset() == timedelta(0)


def test_known_for_never_answers_in_the_future():
    seen = {"first_fetch": utc(FIRST), "first_seen": utc("2026-12-15T03:30")}
    day = date(2026, 12, 21)
    with pytest.raises(ValueError, match="2026-12-21"):
        known_for(day, **seen, now=utc("2026-12-21T14:29"))
    assert known_for(day, **seen, now=utc("2026-12-21T14:30")).at == utc("2026-12-21T14:30")
    with pytest.raises(ValueError, match="2026-12-25"):  # Christmas, in force on the 28th
        known_for(date(2026, 12, 25), **seen, now=utc("2026-12-26T03:30"))
    late = seen | {"first_seen": utc("2026-12-22T03:31")}
    with pytest.raises(ValueError, match="2026-12-21"):
        known_for(day, **late, now=utc(BUILD))


@pytest.mark.parametrize("name", ["first_fetch", "first_seen", "last_run", "now"])
def test_known_for_wants_a_time_zone(name):
    times = dict.fromkeys(("first_fetch", "first_seen", "last_run", "now"), utc(BUILD))
    with pytest.raises(ValueError, match=name):
        known_for(date(2026, 12, 21), **times | {name: datetime(2026, 12, 22, 3, 30)})


# --- two stores -----------------------------------------------------------------------------------


class Memory:
    """What the publisher checks, on tables. ``batches``: what was landed, in order."""

    def __init__(self) -> None:
        self.tables = {c: c.schema.empty_table() for c in CONTRACTS}
        self.batches: list[tuple] = []

    def land(self, contract, table: pa.Table, now: datetime) -> int:
        table = conform(contract, table, now=now, future_tolerance_s=0)
        whole = pa.concat_tables([self.tables[contract], table])
        keys = whole.group_by([*contract.natural_key, "known_at"]).aggregate([])
        assert keys.num_rows == whole.num_rows, "conflicting_republish"
        self.tables[contract] = whole
        self.batches.append((contract, table, now))
        return table.num_rows

    def read(self, contract) -> pa.Table:
        return self.tables[contract]


class Lake:
    def __init__(self, tmp_path) -> None:
        self.cfg = StoreConfig(
            data_root=tmp_path / "store",
            catalog=str(tmp_path / "meta.ducklake"),
            known_at_future_tolerance_s=0,
        )
        self.tables: dict = {}
        for contract in (*CONTRACTS, SOURCES):
            approve_contract(self.cfg, contract, "test")
        start = utc("2026-01-01T00:00")
        self.land(SOURCES, sources_table([discover_sources()["wikipedia"]], known_at=start), start)

    def publish(self, *batches: tuple):
        options = {"landing_root": self.cfg.landing, "run_id": "t", "producer": "test"}
        for contract, table, now in batches:
            write_batch(contract, table, now=now, future_tolerance_s=0, **options)
        self.tables.clear()
        return publish_pending(self.cfg, now=now)

    def land(self, *batch) -> int:
        """The number of new rows; nothing refused."""
        report = self.publish(batch)
        assert (report.exit_code, report.quarantined, report.errors) == (0, [], [])
        return sum(published["rows"] for published in report.published)

    def read(self, contract) -> pa.Table:
        """Every vintage, as the readers of open-data-store take them."""
        if contract not in self.tables:
            with Store.open(self.cfg) as store:
                table = contract.schema.empty_table()
                if store.is_published(contract.table_name):
                    table = store.read_asof(contract.table_name, FAR, vintages=True)
            table = table.select(contract.schema.names).cast(contract.schema)
            self.tables[contract] = table
        return self.tables[contract]


@pytest.fixture
def lake(tmp_path) -> Lake:
    return Lake(tmp_path)


class Runs:
    """The runs of one index on a store, as the nightly step chains them: the rows that the store
    lacks are worked out from what it holds, then landed.

    What the store said at the clock of each run, blocked ones included, is kept: ``check`` reads
    it again. Only the dates before the first one of that time may come since."""

    def __init__(self, store, first: dict[date, frozenset[str]], now: datetime, checks=True):
        self.store, self.first_fetch, self.checks = store, now, checks
        self.last_run: datetime | None = None
        self.reads: dict[datetime, list[dict[tuple, bool]]] = {}
        self.land(first, now)

    @property
    def published(self) -> dict[date, frozenset[str]]:
        return published_compositions(self.store.read(INDEX_SNAPSHOTS), "SPX")

    def blocked(self, now: datetime) -> None:
        """A run that lands nothing (a conflict), or a reader on a night without a run."""
        self.reads[now] = [view(self.store.read(contract), contract, now) for contract in CONTRACTS]

    def land(self, compositions, now: datetime, seen=None, **options) -> tuple[int, int]:
        """The rows landed: snapshots, changes. ``seen``: when the changes of a date were first
        read, this run when not given."""

        def known(day: date) -> Known:
            return known_for(
                day,
                first_fetch=self.first_fetch,
                first_seen=(seen or {}).get(day, now),
                last_run=None if options.get("whole") else self.last_run,
                now=now,
            )

        have, dated = (self.store.read(contract) for contract in CONTRACTS)
        args = {"known": known, "fetched_at": now} | options
        tables = (
            snapshot_rows("SPX", compositions, have, **args),
            change_rows("SPX", compositions, have, dated, **args),
        )
        for contract, table in zip(CONTRACTS, tables, strict=True):
            assert table.schema == contract.schema
            if table.num_rows:
                assert self.store.land(contract, table, now) == table.num_rows
        # the changes are those of the compositions, whatever the store held before
        have, dated = (self.store.read(contract) for contract in CONTRACTS)
        assert active(dated) == {
            f"{day} {kind} {symbol}" for day, kind, symbol in moves(self.published)
        }
        assert change_rows("SPX", {}, have, dated, **args).num_rows == 0
        self.last_run = now
        self.blocked(now)
        if self.checks:
            self.check()
        return tables[0].num_rows, tables[1].num_rows

    def night(self, day: int, page, listing: str, corrections=()):
        """A run through ``advance``; the rows of ``page`` are first read that night."""
        opened = aug(day)
        outcome = night(SMALL, self.published, page, members(listing), opened, corrections)
        assert outcome.status not in ("conflict", "refused")
        return outcome, self.land(outcome.compositions, clock(day))

    def check(self) -> None:
        for at, seen in self.reads.items():
            first = min(key[-1] for key in seen[0])
            for contract, before in zip(CONTRACTS, seen, strict=True):
                again = view(self.store.read(contract), contract, at)
                assert {key: flag for key, flag in again.items() if key[-1] >= first} == before, at


def moves(compositions) -> set[tuple[date, str, str]]:
    return {
        (day, "add" if symbol in new else "remove", symbol)
        for (_, old), (day, new) in pairwise(sorted(compositions.items()))
        for symbol in old ^ new
    }


def view(table: pa.Table, contract, at: datetime) -> dict[tuple, bool]:
    """What the store says at ``at``: the flag of the latest row of each key."""
    flag = "is_member" if contract is INDEX_SNAPSHOTS else "is_active"
    names = [n for n in contract.natural_key if n not in ("source_code", "index_code")]
    visible = asof(table, contract.natural_key, at)
    return {tuple(r[n] for n in names): r[flag] for r in visible.select([*names, flag]).to_pylist()}


def compositions_at(table: pa.Table, at: datetime, code: str = "SPX") -> dict[date, frozenset[str]]:
    return published_compositions(asof(table, INDEX_SNAPSHOTS.natural_key, at), code)


def active(table: pa.Table) -> set[str]:
    rows = latest(table, INDEX_CHANGES.natural_key).filter(pc.field("is_active")).to_pylist()
    return {f"{r['valid_date']} {r['change']} {r['source_symbol']}" for r in rows}


def known_dates(table: pa.Table) -> dict[date, set[tuple]]:
    out = defaultdict(set)
    for r in table.to_pylist():
        out[r["valid_date"]].add((r["known_at"], r["known_at_kind"], r["known_at_basis"]))
    return dict(out)


def identifiers(symbols, source: str = "wikipedia") -> pa.Table:
    fixed = dict.fromkeys(INSTRUMENT_IDENTIFIERS.schema.names) | {
        "id_scheme": "source_symbol",
        "valid_date": date(1990, 1, 1),
        "known_at": utc("2026-01-01T00:00"),
        "known_at_kind": "collected",
        "known_at_basis": "load_time",
        "source_code": source,
    }
    rows = [fixed | {"instrument_id": s, "id_value": f"{source}:{s}"} for s in sorted(symbols)]
    names = INSTRUMENT_IDENTIFIERS.schema.names
    rows = [{n: r[n] for n in names} for r in rows]
    return pa.Table.from_pylist(rows, schema=INSTRUMENT_IDENTIFIERS.schema)


def intervals(store, at: datetime, *, changes: bool, calendar=None, days: int = 45) -> dict:
    """instrument -> its (from, to), read back by open-data-store."""
    snapshots = store.read(INDEX_SNAPSHOTS)
    table = membership_intervals(
        snapshots,
        identifiers(set(snapshots["source_symbol"].to_pylist())),
        index_code="SPX",
        as_of=at,
        staleness_days=days,
        calendar=calendar,
        changes=store.read(INDEX_CHANGES) if changes else None,
    )
    out = defaultdict(list)
    for r in table.to_pylist():
        out[r["instrument_id"]].append((r["valid_from"], r["valid_to"]))
    return dict(out)


def both(store, at: datetime, **options) -> dict:
    """The intervals, which must be the same with and without the change rows."""
    got = intervals(store, at, changes=True, **options)
    assert got == intervals(store, at, changes=False, **options)
    return got


# --- the real pages, a real store -----------------------------------------------------------------


def test_the_first_night_on_the_real_pages(lake):
    """The two S&P 500 pages of 2026-12-21, read on 12-22 at 03:30 UTC, twice."""
    listed = real(SPX, "members", SPX.members_title)
    page = real(SPX, "changes", SPX.changes_title)
    now, since, last = utc("2026-12-22T03:30"), date(2026, 11, 2), date(2026, 12, 21)
    outcome = first_build(SPX, listed, page, (), since=since, opened=last, lag_sessions=5)
    built, days = outcome.compositions, list(outcome.compositions)
    assert days == [since, date(2026, 12, 2), date(2026, 12, 4), last]

    def known(day):
        return known_for(day, first_fetch=now, first_seen=now, now=now)

    args = {"known": known, "fetched_at": now}
    snapshots = snapshot_rows("SPX", built, None, **args)
    changes = change_rows("SPX", built, None, None, **args)
    assert snapshots.num_rows == sum(len(members) for members in built.values())
    assert active(changes) == {f"{c.effective} {c.kind} {c.symbol}" for c in outcome.applied}
    assert changes.num_rows == 8
    openings = {
        day: {(datetime(day.year, day.month, day.day, 14, 30, tzinfo=UTC), *OPENING)}
        for day in days
    }
    assert known_dates(snapshots) == openings
    assert known_dates(changes) == {day: openings[day] for day in days[1:]}
    assert snapshots.to_pylist()[0] == {
        "index_code": "SPX",
        "source_symbol": "A",
        "snapshot_size": 503,
        "weight": None,
        "is_member": True,
        "known_at_basis": "effective_date",
        "valid_date": since,
        "known_at": utc("2026-11-02T14:30"),
        "known_at_kind": "published",
        "source_code": "wikipedia",
        "source_doc_id": None,
    }
    assert changes.filter(pc.field("source_symbol") == "LNG").to_pylist() == [
        {
            "index_code": "SPX",
            "snapshot_source_code": "wikipedia",
            "source_symbol": "LNG",
            "change": "add",
            "reason": None,
            "reference": None,
            "evidence_source": "wikipedia",
            "is_active": True,
            "known_at_basis": "effective_date",
            "valid_date": last,
            "known_at": utc("2026-12-21T14:30"),
            "known_at_kind": "published",
            "source_code": "wikipedia",
            "source_doc_id": None,
        }
    ]

    assert lake.land(INDEX_SNAPSHOTS, snapshots, now) == snapshots.num_rows
    assert lake.land(INDEX_CHANGES, changes, now) == changes.num_rows
    have, dated = lake.read(INDEX_SNAPSHOTS), lake.read(INDEX_CHANGES)
    assert published_compositions(have, "SPX") == built

    # the same night again: no row; and the same batches again: nothing refused, nothing new
    for again in (built, {}):
        assert snapshot_rows("SPX", again, have, **args).num_rows == 0
        assert change_rows("SPX", again, have, dated, **args).num_rows == 0
    assert lake.land(INDEX_SNAPSHOTS, snapshots, now) == 0
    assert lake.land(INDEX_CHANGES, changes, now) == 0

    # the 21st is visible that very night, and from its opening on
    for at, there in ((now, 4), (utc("2026-12-21T14:30"), 4), (utc("2026-12-21T14:29"), 3)):
        assert len(compositions_at(have, at)) == there
    spans = both(lake, now)
    assert spans["LNG"] == spans["ROIV"] == [(last, None)]
    assert spans["ARE"] == spans["MOS"] == [(since, last)]
    assert spans["SN"] == [(date(2026, 12, 2), None)] and spans["AAPL"] == [(since, None)]
    assert len([s for s in spans.values() if s[-1][1] is None]) == 503


# --- restatements, a real store -------------------------------------------------------------------


def test_a_late_row_restates_from_its_date(lake):
    """C and B were announced. The row of the 12th for X is first read on the night of the 18th:
    the dates it changes are known that night only."""
    runs = Runs(lake, held({10: "A B"}), clock(10))
    assert runs.land(held({14: "A B C"}), clock(14), {aug(14): clock(11)}) == (3, 1)
    assert runs.land(held({17: "A C"}), clock(17), {aug(17): clock(11)}) == (2, 1)
    for contract, days in ((INDEX_SNAPSHOTS, (10, 14, 17)), (INDEX_CHANGES, (14, 17))):
        assert known_dates(lake.read(contract)) == {
            aug(day): {(opening(day), *OPENING)} for day in days
        }
    old, before = runs.published, both(lake, clock(17))
    assert before == {
        "A": [(aug(10), None)],
        "B": [(aug(10), aug(17))],
        "C": [(aug(14), None)],
    }

    new = held({12: "A B X", 14: "A B C X", 17: "A C X"})
    assert runs.land(new, clock(18)) == (3 + 4 + 3, 1)
    assert runs.land(new, clock(18)) == runs.land({}, clock(19)) == (0, 0)

    snapshots, changes = lake.read(INDEX_SNAPSHOTS), lake.read(INDEX_CHANGES)
    announced = {
        ("wikipedia", "C", "add", aug(14)): True,
        ("wikipedia", "B", "remove", aug(17)): True,
    }
    for at in (clock(17), clock(18) - MICROSECOND):
        assert compositions_at(snapshots, at) == old
        assert view(changes, INDEX_CHANGES, at) == announced
        assert both(lake, at) == before
    late = {("wikipedia", "X", "add", aug(12)): True}
    assert compositions_at(snapshots, clock(18)) == old | new
    assert view(changes, INDEX_CHANGES, clock(18)) == announced | late
    assert both(lake, clock(18)) == before | {"X": [(aug(12), None)]}
    # what the publisher keeps: the first landing of the 14th, and the new one
    assert known_dates(snapshots)[aug(14)] == {(opening(14), *OPENING), (clock(18), *FETCH)}


def test_an_entry_moves_to_another_date(lake):
    """X was published on the 12th; three nights later the page says the 14th (a typo)."""
    runs = Runs(lake, held({10: "A B"}), clock(10))
    runs.night(12, page_rows("12 +X"), "A B X")
    runs.night(13, page_rows("12 +X", "13 -B"), "A X")
    outcome, landed = runs.night(17, page_rows("13 -B", "14 +X"), "A X")
    assert outcome.compositions == held({12: "A B", 13: "A", 14: "A X"})
    assert landed == (3 + 2 + 2, 2)
    snapshots, changes = lake.read(INDEX_SNAPSHOTS), lake.read(INDEX_CHANGES)
    assert active(changes) == {"2026-08-13 remove B", "2026-08-14 add X"}
    kept, moved = ("wikipedia", "B", "remove", aug(13)), ("wikipedia", "X", "add", aug(12))
    for at, there in ((clock(17) - MICROSECOND, True), (clock(17), False)):
        seen = view(changes, INDEX_CHANGES, at)
        assert (seen[moved], seen[kept]) == (there, True)
        assert (("wikipedia", "X", "add", aug(14)) in seen) is not there
        assert view(snapshots, INDEX_SNAPSHOTS, at)["X", aug(12)] is there
        assert both(lake, at) == {
            "A": [(aug(10), None)],
            "B": [(aug(10), aug(13))],
            "X": [(aug(12 if there else 14), None)],
        }


def test_an_entry_taken_back_then_given_again(lake):
    """The row for X lived from the night of the 12th to the 14th, and the list never showed it: X
    is dropped by a row of its own on each date, and its change is retired. Then the row is back,
    in the list too: the entry comes back, known since that night."""
    runs = Runs(lake, held({10: "A C"}), clock(10))
    runs.night(12, page_rows("12 +X"), "A C")
    runs.night(14, page_rows("12 +X", "14 +B -C"), "A B")
    assert runs.published == held({10: "A C", 12: "A C X", 14: "A B X"})
    outcome, landed = runs.night(17, page_rows("14 +B -C"), "A B")
    assert outcome.compositions == held({12: "A C", 14: "A B"}) and landed == (3 + 3, 1)
    snapshots, changes = lake.read(INDEX_SNAPSHOTS), lake.read(INDEX_CHANGES)
    entry, dates = ("wikipedia", "X", "add", aug(12)), (aug(12), aug(14))
    for at, there in ((clock(17) - MICROSECOND, True), (clock(17), False)):
        assert view(changes, INDEX_CHANGES, at)[entry] is there
        assert {view(snapshots, INDEX_SNAPSHOTS, at)["X", day] for day in dates} == {there}
        assert ("X" in both(lake, at)) is there
    assert active(changes) == {"2026-08-14 add B", "2026-08-14 remove C"}
    assert both(lake, clock(17)) == {
        "A": [(aug(10), None)],
        "B": [(aug(14), None)],
        "C": [(aug(10), aug(14))],
    }
    sizes = latest(snapshots, INDEX_SNAPSHOTS.natural_key)["snapshot_size"].to_pylist()
    assert set(sizes) == {2}

    assert runs.night(18, page_rows("12 +X", "14 +B -C"), "A B X")[1] == (3 + 3, 1)
    assert "X" not in both(lake, clock(18) - MICROSECOND)
    assert both(lake, clock(18))["X"] == [(aug(12), None)]


def test_a_change_held_up_by_a_conflict_is_known_when_it_lands(lake):
    """Announced for the 12th, blocked on the nights of the 12th and the 13th, landed on the 14th:
    what the store said on the blocked nights stays. So does it for a row first read on one of
    them, and for the change of the 14th, although only that night judges it: both are built on
    the change of the 12th."""
    runs = Runs(lake, held({10: "A B"}), clock(10))
    for day in (12, 13):
        runs.blocked(clock(day))
        runs.last_run = clock(day)
    seen = {aug(12): clock(11), aug(13): clock(13), aug(14): clock(11)}
    new = held({12: "A B C", 13: "A B C X", 14: "A B C X Y"})
    assert runs.land(new, clock(14), seen) == (3 + 4 + 5, 3)
    snapshots, changes = lake.read(INDEX_SNAPSHOTS), lake.read(INDEX_CHANGES)
    landed = {aug(day): {(clock(14), *FETCH)} for day in (12, 13, 14)}
    assert known_dates(snapshots) == {aug(10): {(opening(10), *OPENING)}} | landed
    assert known_dates(changes) == landed | {aug(14): {(opening(14), *OPENING)}}
    for day in (12, 13):
        assert both(lake, clock(day)) == {"A": [(aug(10), None)], "B": [(aug(10), None)]}


def test_the_publisher_refuses_a_published_date_with_its_old_date_of_knowledge(lake):
    """Why a restatement never uses ``known``: the publisher sets the whole batch aside."""
    runs = Runs(lake, held({10: "A B"}), clock(10))
    again = snapshot_rows(
        "SPX",
        held({10: "A B C"}),
        None,  # as if the store had not been read
        known=lambda day: Known(opening(10), *OPENING),
        fetched_at=clock(12),
    )
    report = lake.publish((INDEX_SNAPSHOTS, again, clock(12)))
    assert [batch["reasons"] for batch in report.quarantined] == [["conflicting_republish:2"]]
    assert runs.published == held({10: "A B"})
    assert runs.land(held({10: "A B C"}), clock(12)) == (3, 0)
    assert runs.published == held({10: "A B C"})


# --- when a date is known -------------------------------------------------------------------------


@pytest.fixture
def runs() -> Runs:
    return Runs(Memory(), held({10: "A B"}), clock(10))


def test_a_composition_is_not_known_before_the_one_it_is_built_on(runs):
    """The night of the 17th reads a late row for the 12th and applies a change announced for the
    17th: that composition holds X, which nobody knew at the opening."""
    runs.land(held({12: "A B X", 17: "A B X Y"}), clock(17), {aug(17): clock(11)})
    assert known_dates(runs.store.read(INDEX_SNAPSHOTS)) == {
        aug(10): {(opening(10), *OPENING)},
        aug(12): {(clock(17), *FETCH)},
        aug(17): {(clock(17), *FETCH)},
    }
    # the change itself was known at its opening
    assert known_dates(runs.store.read(INDEX_CHANGES)) == {
        aug(12): {(clock(17), *FETCH)},
        aug(17): {(opening(17), *OPENING)},
    }


def test_nor_before_a_published_one_restated_since(runs):
    """The 14th was restated on the night of the 24th. The run after lands the 17th, announced
    before: held up, it is known that night; and were its opening given, it would still be, being
    built on what the store did not have."""
    runs.land(held({14: "A B C"}), clock(14))
    runs.land(held({14: "A B C X"}), clock(24))
    new, have = held({17: "A B C X Y"}), runs.store.read(INDEX_SNAPSHOTS)
    args = {"known": lambda day: Known(opening(17), *OPENING), "fetched_at": clock(25)}
    assert known_dates(snapshot_rows("SPX", new, have, **args)) == {aug(17): {(clock(25), *FETCH)}}
    runs.land(new, clock(25), {aug(17): clock(11)})
    for contract in CONTRACTS:
        assert known_dates(runs.store.read(contract))[aug(17)] == {(clock(25), *FETCH)}


def test_a_date_is_known_when_its_newest_row_is(runs):
    """A left the composition of the 12th on the 14th, C came in on the 20th: the row of A is
    older. A restatement dated between the two would hide behind the rows of the 20th."""
    for members_, day in (("A B X", 12), ("B X", 14), ("B C X", 20)):
        runs.land(held({12: members_}), clock(day))
    have = runs.store.read(INDEX_SNAPSHOTS)
    args = {"known": lambda day: None, "fetched_at": clock(17)}
    for table in (have, have.take(list(range(have.num_rows))[::-1])):
        with pytest.raises(ValueError, match="2026-08-21T03:30"):
            snapshot_rows("SPX", held({12: "B X"}), table, **args)


def test_a_date_between_published_ones_is_a_restatement(runs):
    """The store already said, on the 17th, that nothing had happened on the 12th. ``known`` is
    not asked for it, whatever the page's history says; before the first date it is: the store
    had said nothing."""
    runs.land(held({17: "A B"}), clock(17))

    def known(day):
        assert day == aug(7)
        return Known(opening(7), *OPENING)

    new, have = held({7: "A", 12: "A B X", 17: "A B X"}), runs.store.read(INDEX_SNAPSHOTS)
    args = {"known": known, "fetched_at": clock(19)}
    assert known_dates(snapshot_rows("SPX", new, have, **args)) == {
        aug(7): {(opening(7), *OPENING)},
        aug(12): {(clock(19), *FETCH)},
        aug(17): {(clock(19), *FETCH)},
    }
    # the 10th, the first date until now, becomes an entry: the store had not said it
    assert known_dates(change_rows("SPX", new, have, None, **args)) == {
        aug(10): {(clock(19), *FETCH)},
        aug(12): {(clock(19), *FETCH)},
    }


def test_a_late_entry_of_a_symbol_that_has_left(runs):
    """X was a member from the 12th to the 14th; both rows are read on the 20th. The composition
    of the 14th, published, does not change: the exit is new all the same, known that night."""
    runs.land(held({14: "A B C"}), clock(14), {aug(14): clock(11)})
    assert runs.land(held({12: "A B X"}), clock(20)) == (3, 2)
    rows = runs.store.read(INDEX_CHANGES).filter(pc.field("source_symbol") == "X")
    assert known_dates(rows) == {day: {(clock(20), *FETCH)} for day in (aug(12), aug(14))}


def test_dates_without_session(runs):
    """Saturday the 15th: in force, and known, on Monday the 17th; then moved to the Monday."""
    runs.land(held({15: "A B X"}), clock(17), {aug(15): clock(11)})
    for contract in CONTRACTS:
        assert known_dates(runs.store.read(contract))[aug(15)] == {(opening(17), *OPENING)}
    assert both(runs.store, clock(17))["X"] == [(aug(15), None)]
    assert runs.land(held({15: "A B", 17: "A B X"}), clock(18)) == (3 + 3, 2)
    assert both(runs.store, clock(18))["X"] == [(aug(17), None)]
    # a history from New Year's Day, the default first date
    store, new_year = Memory(), date(2015, 1, 1)
    built = {new_year: frozenset("A"), date(2015, 1, 5): frozenset("AB")}
    assert Runs(store, built, clock(10)).land(built, clock(11)) == (0, 0)
    assert known_dates(store.read(INDEX_SNAPSHOTS)) == {
        new_year: {(utc("2015-01-02T14:30"), *OPENING)},
        date(2015, 1, 5): {(utc("2015-01-05T14:30"), *OPENING)},
    }


def test_a_restatement_must_come_after_what_it_replaces(runs):
    """An archived page read before the last run cannot date a restatement: the publisher would
    refuse it, or the older rows would stay the latest and hide it."""
    runs.land(held({14: "A B C"}), clock(14), {aug(14): clock(11)})
    have, changes = (runs.store.read(contract) for contract in CONTRACTS)

    def known(day):
        return Known(opening(day.day), *OPENING)

    for at in (opening(14), clock(12)):
        args = {"known": known, "fetched_at": at}
        with pytest.raises(ValueError, match="2026-08-14T13:30"):
            snapshot_rows("SPX", held({10: "A"}), have, **args)
        with pytest.raises(ValueError, match="2026-08-14T13:30"):
            change_rows("SPX", held({14: "A B"}), have, changes, **args)
        # the compositions are published already, the retirement is not
        with pytest.raises(ValueError, match="2026-08-14T13:30"):
            change_rows("SPX", {}, have.filter(pc.field("source_symbol") != "C"), changes, **args)
        # nothing to restate: the time is not used
        for new in ({}, held({10: "A B", 14: "A B C"})):
            assert snapshot_rows("SPX", new, have, **args).num_rows == 0
            assert change_rows("SPX", new, have, changes, **args).num_rows == 0
        # and nothing is known after the run
        with pytest.raises(ValueError, match="2026-08-17T13:30"):
            snapshot_rows("SPX", held({17: "A"}), have, **args)
    args = {"known": known, "fetched_at": datetime(2026, 8, 20)}
    with pytest.raises(ValueError, match="fetched_at"):
        snapshot_rows("SPX", {}, have, **args)
    with pytest.raises(ValueError, match="fetched_at"):
        change_rows("SPX", {}, have, changes, **args)


# --- which rows -----------------------------------------------------------------------------------


def test_a_history_built_again_restates_every_published_date(runs):
    """Two quiet weeks left the snapshots of the 17th and the 24th. A first build of the same
    history gives the dates with a change only: the others follow the composition in force."""
    for day in (17, 24):
        runs.land(held({day: "A B"}), clock(day))
    built = held({5: "A", 10: "A C", 19: "A C D"})
    assert runs.land(built, clock(26), whole=True) == (1 + 3 + 3 + 3 + 4, 2)
    assert runs.published == held({5: "A", 10: "A C", 17: "A C", 19: "A C D", 24: "A C D"})
    assert runs.land(built, clock(27), whole=True) == (0, 0)
    # without it, a date that is not given is a date that does not change
    assert runs.land(held({10: "A"}), clock(28)) == (2, 2)
    assert runs.published[aug(17)] == frozenset("AC")
    # dates before the history built again are not touched
    assert runs.land(held({19: "A"}), clock(29), whole=True) == (3 + 3, 2)
    assert runs.published == held({5: "A", 10: "A", 17: "A C", 19: "A", 24: "A"})


def test_changes_lost_before_they_were_published_come_back(runs):
    """The run was killed between its two batches, on either side. The changes are known when they
    land: the reads of that night did not have them."""
    new, seen = held({14: "A B C"}), {aug(14): clock(11)}
    runs.land(new, clock(14), seen)
    have, changes = (runs.store.read(contract) for contract in CONTRACTS)
    args = {"known": lambda day: Known(opening(day.day), *OPENING), "fetched_at": clock(15)}
    lost = change_rows("SPX", {}, have, None, **args)
    assert active(lost) == active(changes) == {"2026-08-14 add C"}
    assert known_dates(lost) == {aug(14): {(clock(15), *FETCH)}}
    # the snapshots are the ones lost: their change waits for them, or is retired by a date after
    first = have.filter(pc.field("valid_date") == aug(10))
    assert change_rows("SPX", new, first, changes, **args).num_rows == 0
    # a retirement landed without its snapshots: the change comes back after it, not hidden by it
    taken_back = change_rows("SPX", held({14: "A B"}), have, changes, **args)
    changes_now = pa.concat_tables([changes, taken_back])
    back = change_rows("SPX", {}, have, changes_now, **args | {"fetched_at": clock(16)})
    assert back["is_active"].to_pylist() == [True]
    assert known_dates(back) == {aug(14): {(clock(16), *FETCH)}}
    # the same when the retired change is of a date without snapshots, whatever ``known`` says
    dropped = pa.concat_tables([changes, change_rows("SPX", {}, first, changes, **args)])
    assert active(dropped) == set()
    back = change_rows("SPX", new, first, dropped, **args | {"fetched_at": clock(16)})
    assert known_dates(back) == {aug(14): {(clock(16), *FETCH)}}
    # a store without any composition says nothing about the changes
    assert change_rows("SPX", {}, None, changes, **args).num_rows == 0
    assert change_rows("SPX", held({14: "A B C"}), None, changes, **args).num_rows == 0


def test_other_sources_and_indices_are_not_read(runs):
    """The export's compositions, the changes it confirmed (one evidenced by this package on the
    export's symbols) and the Nasdaq-100 are in the same tables."""
    args = {"known": lambda day: Known(opening(day.day), *OPENING), "fetched_at": clock(12)}
    others = held({10: "A P", 11: "A P Q", 12: "A Q"})
    foreign = (
        snapshot_rows("SPX", others, None, **args),
        change_rows("SPX", others, None, None, **args),
    )
    assert runs.land(held({12: "A B X"}), clock(12)) == (3, 1)
    for contract, table, names in (
        (INDEX_SNAPSHOTS, foreign[0], ("source_code", "index_code")),
        (INDEX_CHANGES, foreign[1], ("source_code", "index_code", "snapshot_source_code")),
    ):
        for name in names:
            other = pa.array(["OTHER"] * table.num_rows)
            at = table.schema.get_field_index(name)
            runs.store.land(
                contract, table.set_column(at, table.schema.field(name), other), clock(12)
            )
    assert runs.published == held({10: "A B", 12: "A B X"})

    have, changes = (runs.store.read(contract) for contract in CONTRACTS)
    args["fetched_at"] = clock(20)
    assert snapshot_rows("SPX", {}, have, **args).num_rows == 0
    assert change_rows("SPX", {}, have, changes, **args).num_rows == 0
    new = held({12: "A B"})
    assert snapshot_rows("SPX", new, have, **args).num_rows == 3
    retired = change_rows("SPX", new, have, changes, **args).to_pylist()
    names = ("source_code", "index_code", "snapshot_source_code", "source_symbol", "is_active")
    assert [tuple(row[name] for name in names) for row in retired] == [
        ("wikipedia", "SPX", "wikipedia", "X", False)
    ]


def test_nothing_to_say():
    args = {"known": lambda day: None, "fetched_at": clock(10)}
    empty = {contract: contract.schema.empty_table() for contract in CONTRACTS}
    assert published_compositions(empty[INDEX_SNAPSHOTS], "SPX") == {}
    for have, changes in ((None, None), empty.values()):
        assert snapshot_rows("SPX", {}, have, **args).equals(empty[INDEX_SNAPSHOTS])
        assert change_rows("SPX", {}, have, changes, **args).equals(empty[INDEX_CHANGES])
    # no row can say that an index is empty: the date would be lost
    with pytest.raises(ValueError, match="SPX.*2026-08-12"):
        snapshot_rows("SPX", held({10: "A", 12: ""}), None, **args)


def test_the_change_rows_date_an_entry_after_a_review_without_change():
    """The review of 2026-09-21 changes nothing, X comes in on the 23rd. A reader that has the
    review calendar would take X in from the review on: the change row gives its own day."""
    runs, own_day = Runs(Memory(), held({31: "A"}), clock(31)), date(2026, 9, 23)
    at = utc("2026-09-24T03:30")
    assert runs.land({own_day: frozenset("AX")}, at) == (2, 1)
    calendar = calendar_table(
        source_code="mof",
        start=date(2026, 1, 1),
        end_year=2026,
        load_time=utc("2026-09-01T00:00"),
        indices=["SPX"],
    )
    own = {"A": [(aug(31), None)], "X": [(own_day, None)]}
    assert intervals(runs.store, at, changes=True, calendar=calendar) == own
    assert both(runs.store, at) == own
    review = intervals(runs.store, at, changes=False, calendar=calendar)
    assert review["X"] == [(date(2026, 9, 21), None)]


# --- whole histories ------------------------------------------------------------------------------


def opening_of(day: date) -> datetime:
    """Summer in New York, Labor Day apart."""
    while day.weekday() > 4 or day == date(2026, 9, 7):
        day += timedelta(days=1)
    return datetime(day.year, day.month, day.day, 13, 30, tzinfo=UTC)


def months_of_nights(seed: int) -> tuple[Memory, int, int]:
    """Seven weeks of runs through ``advance`` on an invented index: rows announced, read on their
    day or up to 4 days late, late lists, weekly snapshots, one false entry that a correction takes
    back three days later. A run on most nights, weekends included, sometimes one more in the
    evening, after the close; one in five is blocked, besides the real conflicts. The store, how
    many published dates were restated and how many changes retired.

    The checks know the pages and their dates, not the module: no entry or exit shows in the store
    before its opening and its first reading, and what the store said at the clock of any run, of a
    blocked one, or of a night without a run, is what it says of that time in the end. (Not so on
    the day itself, between the opening and the run that judges it: that is what the opening
    means.)"""
    dice, store = random.Random(seed), Memory()
    truth, changes = invented(dice)
    truth = {day: composition | {"STAYS"} for day, composition in truth.items()}
    start = day = min(truth)
    delay = {c: timedelta(dice.choice((-9, -9, -9, 0, 1, 4))) for c in changes}
    list_delay = {d: timedelta(dice.choice((0, 0, 1, 3))) for d in truth}
    wrong = start + timedelta(days=7 * dice.randint(1, 3) + dice.randint(0, 4))
    false = Change(wrong, "add", "FALSE")
    review = Correction("SPX", wrong, "ignore_add", "FALSE", None, "https://example.com/notice")

    def at(day: date, hours: float) -> datetime:
        return datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(hours=hours)

    first_read: dict[tuple[date, str, str], datetime] = {}
    runs, restated = Runs(store, {start: truth[start]}, at(start, 27.5), checks=False), 0
    opened = start
    while day < date(2026, 9, 14):
        day += timedelta(days=1)
        last = day >= date(2026, 9, 11)  # the end is quiet
        opened = day if opening_of(day).date() == day else opened
        page = [c for c in changes if c.effective + delay[c] <= day]
        page += [false] if wrong <= day else []
        listing = set(truth[start])
        for c in changes:
            if c.effective + list_delay[c.effective] <= day:
                (listing.add if c.kind == "add" else listing.discard)(c.symbol)
        fixes = (review,) if wrong + timedelta(days=3) <= day else ()
        for now, share in ((at(day, 21), 0.2), (at(day, 27.5), 0.85)):
            if dice.random() > share and not last:
                if now == at(day, 27.5):
                    runs.blocked(now)
                continue
            for c in page:
                first_read.setdefault((c.effective, c.kind, c.symbol), now)
            had = runs.published
            outcome = night(SMALL, had, page, members(" ".join(sorted(listing))), opened, fixes)
            if outcome.status in ("conflict", "refused") or (dice.random() < 0.2 and not last):
                runs.blocked(now)
                runs.last_run = now
                continue
            whole = had | outcome.compositions
            seen: dict[date, datetime] = {}
            for d, *change in moves(whole):
                seen[d] = max(first_read[d, *change], seen.get(d, at(start, 0)))
            runs.land(outcome.compositions, now, seen)
            assert runs.published == whole
            restated += len(had.keys() & outcome.compositions.keys())
            if (opened - max(whole)).days > 7:
                runs.land({opened: whole[max(whole)]}, now)
    assert outcome.status == "good" and same_history(runs.published, truth)

    runs.check()
    snapshots, dated = (store.read(contract) for contract in CONTRACTS)
    for r in dated.to_pylist():
        key = r["valid_date"], r["change"], r["source_symbol"]
        assert r["known_at"] >= max(opening_of(key[0]), first_read[key]), key
    for moment in sorted(set(snapshots["known_at"].to_pylist())):
        for key in moves(compositions_at(snapshots, moment)):
            assert moment >= max(opening_of(key[0]), first_read[key]), (moment, key)
    assert set(both(store, now, days=400)) == set().union(*truth.values())
    return store, restated, pc.sum(pc.invert(dated["is_active"])).as_py() or 0


def test_months_of_nights():
    done = [months_of_nights(seed) for seed in range(30)]
    assert sum(restated for _, restated, _ in done) > 50
    assert sum(retired for *_, retired in done) > 20
    # the opening is still what an ordinary night gives to an announced change
    how = [basis for store, *_ in done for basis in store.read(INDEX_CHANGES)["known_at_basis"]]
    assert 0.2 < sum(basis.as_py() == "effective_date" for basis in how) / len(how) < 0.8


def test_months_of_nights_in_a_real_store(lake):
    """Every batch of one of these histories, in order: the publisher refuses none, writes each
    row, and the store then holds what ``Memory`` says."""
    store, restated, retired = months_of_nights(38)
    assert restated > 5 and retired and len(store.batches) > 20
    report = lake.publish(*store.batches)
    assert (report.exit_code, report.quarantined, report.errors) == (0, [], [])
    assert (len(report.published), report.skipped_rows) == (len(store.batches), 0)
    for contract in CONTRACTS:
        order = [(name, "ascending") for name in (*contract.natural_key, "known_at")]
        assert lake.read(contract).sort_by(order).equals(store.read(contract).sort_by(order))
