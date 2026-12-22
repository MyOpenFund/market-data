"""The composition step, run after run (chantier 7, task 6).

``Nights`` chains runs of ``pipeline.compositions`` as the night does: a fake Wikipedia, a page
archive, and a store that is read before each run and gets what the run landed after it. ``Tables``
applies the publisher's rules to tables; ``Real`` is a DuckDB store. The invented indices are those
of ``test_compositions_timeline`` (August 2026: New York opens at 13:30 UTC; the run that judges a
day has its clock at 03:30 UTC the day after)."""

import json
import random
import shutil
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from open_data_store.contracts.rules import conform
from open_data_store.contracts.standard.market import (
    INDEX_CHANGES,
    INDEX_SNAPSHOTS,
    INSTRUMENT_IDENTIFIERS,
)
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.market._mapping import resolve, symbol_mappings
from open_data_store.market.asof import latest
from open_data_store.market.membership import membership_intervals
from open_data_store.publisher import approve_contract, publish_pending
from open_data_store.reader import Store
from open_data_store.sources import (
    discover_sources,
    infos_from_table,
    published_sources,
    sources_table,
)
from test_compositions_links import mapped
from test_compositions_rows import Lake, active, compositions_at, moves, utc, view
from test_compositions_timeline import (
    FIXTURES,
    SMALL,
    SMALL_NDX,
    SPX,
    aug,
    fix,
    invented,
    rows,
    same_history,
)
from wikipedia_pages import Clock, Wikipedia, changes_html, members_html

from market_data import pipeline
from market_data.compositions import step
from market_data.compositions.pages import Change, PageArchive, parse_members
from market_data.compositions.rows import published_compositions
from market_data.compositions.timeline import load_corrections

MARKET = (INDEX_SNAPSHOTS, INDEX_CHANGES, INSTRUMENT_IDENTIFIERS)
OPENING, FETCH = "effective_date", "fetch_time"


def at(day: int, hour: float = 27.5) -> datetime:
    """By default the run that judges that day of August."""
    return utc("2026-08-01T00:00") + timedelta(days=day - 1, hours=hour)


# --- the harness ----------------------------------------------------------------------------------


class Tables:
    """What the publisher checks, on tables."""

    def __init__(self) -> None:
        self.rows = {contract: contract.schema.empty_table() for contract in MARKET}
        self.sources: dict = {}

    def add(self, contract, table: pa.Table, now: datetime) -> int:
        table = conform(contract, table, now=now, future_tolerance_s=0)
        whole = pa.concat_tables([self.rows[contract], table])
        keys = whole.group_by([*contract.natural_key, "known_at"]).aggregate([])
        assert keys.num_rows == whole.num_rows, "conflicting_republish"
        self.rows[contract] = whole
        return table.num_rows

    def read(self, contract) -> pa.Table:
        return self.rows[contract]

    def publish(self, landing: Path, now: datetime) -> dict[str, int]:
        done = {}
        for batch in landing.glob("sources_v1/*/data.parquet"):
            table = pq.read_table(batch).select(SOURCES.schema.names).cast(SOURCES.schema)
            self.sources |= infos_from_table(table)
        for contract in MARKET:
            for batch in landing.glob(f"{contract.table_name}/*/data.parquet"):
                table = pq.read_table(batch).select(contract.schema.names).cast(contract.schema)
                assert set(table["source_code"].to_pylist()) <= self.sources.keys()
                done[contract.name] = self.add(contract, table, now)
        shutil.rmtree(landing, ignore_errors=True)
        return done


class Real(Tables):
    """The same on a DuckDB store: the publisher itself, without tolerance for the future."""

    def __init__(self, tmp_path: Path) -> None:
        self.cfg = Lake(tmp_path).cfg
        approve_contract(self.cfg, INSTRUMENT_IDENTIFIERS, "test")
        start = utc("2026-01-01T00:00")
        declared = [discover_sources()[code] for code in ("massive", "manual")]
        self.add(SOURCES, sources_table(declared, known_at=start), start)

    @property
    def sources(self) -> dict:
        with Store.open(self.cfg) as store:
            return published_sources(store)

    def add(self, contract, table: pa.Table, now: datetime) -> int:
        from open_data_store.writer.batch import write_batch

        write_batch(contract, table, landing_root=self.cfg.landing, run_id="t", producer="test")
        return self.publish(self.cfg.landing, now).get(contract.name, 0)

    def read(self, contract) -> pa.Table:
        with Store.open(self.cfg) as store:
            if not store.is_published(contract.table_name):
                return contract.schema.empty_table()
            far = datetime(2030, 1, 1, tzinfo=UTC)
            table = store.read_asof(contract.table_name, far, vintages=True)
        return table.select(contract.schema.names).cast(contract.schema)

    def publish(self, landing: Path, now: datetime) -> dict[str, int]:
        report = publish_pending(self.cfg, now=now)
        assert (report.exit_code, report.quarantined, report.errors) == (0, [], [])
        assert report.skipped_rows == 0 and report.skipped_duplicates == []
        return {p["contract"].rpartition("_v")[0]: p["rows"] for p in report.published}


class Nights:
    def __init__(
        self, tmp_path: Path, store=None, rules=(SMALL,), since: date | None = None
    ) -> None:
        self.root, self.store, self.rules = tmp_path, store or Tables(), rules
        self.landing = self.store.cfg.landing if isinstance(store, Real) else tmp_path / "landing"
        self.wiki, self.archive = Wikipedia(), PageArchive(tmp_path / "archive")
        self.options = {"since": since or aug(3), "corrections": ()}
        self.clock = Clock(at(1))
        self.landed: dict[str, int] = {}
        self.result = None

    def page(self, listing: str, *lines: str | Change, rule=SMALL, same=None) -> None:
        """What the two pages of an index say from now on."""
        changes = [
            c for line in lines for c in ([line] if isinstance(line, Change) else rows(line))
        ]
        self.wiki.pages[rule.members_title] = members_html(listing, same, rule.has_cik)
        self.wiki.pages[rule.changes_title] = changes_html(changes)

    def daily(self, *lines: str) -> None:
        self.store.add(INSTRUMENT_IDENTIFIERS, mapped(*lines, at=at(1)), at(1))

    def compute(self, now: datetime, ask: bool = True, write: bool = True, **options):
        self.clock.at = now - timedelta(seconds=1)
        client = self.wiki.client(self.archive, self.clock) if ask and write else None
        given = {"rules": self.rules, "published": self.store.sources} | self.options | options
        self.result, report = pipeline.compositions(
            given.pop("rules"),
            client=client,
            archive=self.archive,
            snapshots=self.store.read(INDEX_SNAPSHOTS),
            changes=self.store.read(INDEX_CHANGES),
            identifiers=self.store.read(INSTRUMENT_IDENTIFIERS),
            daily_code="massive",
            now=self.clock,
            run_id=f"{now:%Y%m%dT%H%M}",
            write=write,
            landing=self.landing if write else None,
            reports=self.root / "reports" if write else None,
            **given,
        )
        return report

    def run(self, now: datetime | int, **options) -> pipeline.CompositionReport:
        """One run, and what it landed published."""
        report = self.compute(at(now) if isinstance(now, int) else now, **options)
        self.landed = self.store.publish(self.landing, self.clock())
        return report

    def held(self, code: str = "SPX") -> dict[date, frozenset[str]]:
        return published_compositions(self.store.read(INDEX_SNAPSHOTS), code)

    def said(self, code: str = "SPX") -> dict[int, str]:
        """Day of August -> the members."""
        return {day.day: " ".join(sorted(m)) for day, m in self.held(code).items()}

    def known(self, day: date, contract=INDEX_SNAPSHOTS, code: str = "SPX") -> set[tuple]:
        table = self.store.read(contract)
        mine = table.filter((pc.field("valid_date") == day) & (pc.field("index_code") == code))
        pairs = zip(mine["known_at_basis"].to_pylist(), mine["known_at"].to_pylist(), strict=True)
        return set(pairs)

    def detail(self) -> dict:
        return json.loads((self.result.run_dir / pipeline.COMPOSITIONS_FILE).read_text())


@pytest.fixture
def nights(tmp_path) -> Nights:
    return Nights(tmp_path)


def opening(day: int) -> datetime:
    return at(day, 13.5)


# --- the real pages -------------------------------------------------------------------------------


def real_page(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


@pytest.fixture
def saved(tmp_path) -> Nights:
    """The S&P 500 pages of 2026-12-21 evening, and a small Nasdaq-100."""
    nights = Nights(tmp_path, Real(tmp_path), (SPX, SMALL_NDX), date(2026, 11, 2))
    nights.options["corrections"] = load_corrections()
    nights.wiki.pages[SPX.members_title] = real_page("spx_members.html")
    nights.wiki.pages[SPX.changes_title] = real_page("spx_changes.html")
    nights.page("AAPL MSFT NVDA", rule=SMALL_NDX)
    return nights


REPLAY = utc("2026-12-22T03:30")


def test_replay_of_2026_12_21(saved):
    """The first night of a store that has never seen Wikipedia, then the same night again."""
    report = saved.run(REPLAY)
    assert report.status == {"SPX": "list_late", "NDX": "good"}
    assert report.changes == {"SPX": ("+LNG", "+ROIV", "-ARE", "-MOS")}
    assert (saved.result.outcome, saved.result.counts["requests"]) == ("ok", 4)
    assert saved.wiki.agents == {"synthetic-tool/0.1 (someone@example.org)"}
    snapshots = saved.store.read(INDEX_SNAPSHOTS)
    tonight = compositions_at(snapshots, saved.clock.at)
    in_force = {day: tonight[max(d for d in tonight if d <= day)] for day in (
        date(2026, 12, 18), date(2026, 12, 21))}  # fmt: skip
    assert {"ARE", "MOS"} <= in_force[date(2026, 12, 18)]
    assert {"LNG", "ROIV"} <= in_force[date(2026, 12, 21)]
    assert not {"ARE", "MOS"} & in_force[date(2026, 12, 21)]
    assert len(in_force[date(2026, 12, 21)]) == 503
    assert saved.known(date(2026, 12, 21)) == {(OPENING, utc("2026-12-21T14:30"))}
    assert set(snapshots["weight"].to_pylist()) == {None}
    before = [saved.store.read(contract).num_rows for contract in MARKET]
    assert before[0] == saved.landed["index_snapshots"] > 2000

    again = saved.run(REPLAY + timedelta(minutes=10))
    assert (again.status, again.changes) == (report.status, report.changes)
    assert saved.landed == {}
    assert [saved.store.read(contract).num_rows for contract in MARKET] == before


def every_day(snapshots: pa.Table, since: date, clock: datetime) -> list[int]:
    """The number of members on each day from ``since`` to the clock, as the readers count them."""
    symbols = set(snapshots["source_symbol"].to_pylist())
    names = mapped(*(f"wikipedia:{s} {s} 1990-01-01" for s in sorted(symbols)), source="wikipedia")
    spans = membership_intervals(snapshots, names, index_code="SPX", as_of=clock).to_pylist()
    count = [0] * ((clock.date() - since).days + 2)
    for span in spans:
        count[(span["valid_from"] - since).days] += 1
        if span["valid_to"]:
            count[(span["valid_to"] - since).days] -= 1
    total = [sum(count[:1])]
    for step_ in count[1:-1]:
        total.append(total[-1] + step_)
    return total


@pytest.mark.parametrize("fill_days", [step.FILL_DAYS, 10_000])
def test_the_history_is_never_empty(tmp_path, monkeypatch, fill_days):
    """Since 2015, 21 gaps between two changes of the S&P 500 are longer than the 45 days a
    composition is valid. With the dates in between, the readers find the index on every day; and
    as it was known on that day."""
    monkeypatch.setattr(step, "FILL_DAYS", fill_days)
    since = date(2015, 1, 1)
    nights = Nights(tmp_path, rules=(SPX,), since=since)
    nights.options["corrections"] = load_corrections()
    nights.wiki.pages[SPX.members_title] = real_page("spx_members.html")
    nights.wiki.pages[SPX.changes_title] = real_page("spx_changes.html")
    assert nights.run(REPLAY).status == {"SPX": "list_late"}
    dates = sorted(nights.held())
    assert dates[0] == since and dates[-1] == date(2026, 12, 21)
    snapshots = nights.store.read(INDEX_SNAPSHOTS)
    members = every_day(snapshots, since, nights.clock.at)
    holes = [since + timedelta(days=n) for n, count in enumerate(members) if not count]
    if fill_days == 10_000:
        assert {date(2016, 8, 25), date(2020, 9, 1)} <= set(holes)
        return
    assert holes == [] and min(members) >= 495
    assert max((b - a).days for a, b in pairwise(dates)) <= fill_days
    # the whole history is known at the opening of its day, the added dates included
    assert set(snapshots["known_at_basis"].to_pylist()) == {OPENING}
    for day in ("2015-01-02T22:00", "2016-08-25T22:00", "2020-09-01T22:00"):
        assert every_day(snapshots, since, utc(day))[-1] >= 495, day
    # they bring no change, and the night after adds nothing
    assert active(nights.store.read(INDEX_CHANGES)) == {
        f"{day} {kind} {symbol}" for day, kind, symbol in moves(nights.held())
    }
    nights.run(REPLAY + timedelta(minutes=10))
    assert nights.landed == {}


# --- ordinary nights ------------------------------------------------------------------------------


def test_a_new_entry_appears_on_its_day(nights):
    nights.page("A B", "10 +C -A")
    report = nights.run(5)
    assert (report.status, report.changes) == ({"SPX": "good"}, {})
    nights.run(6)
    assert nights.landed == {}
    nights.run(7)
    assert nights.said() == {3: "A B"}
    report = nights.run(10)  # Monday: the list is late
    assert (report.status, report.changes) == ({"SPX": "list_late"}, {"SPX": ("+C", "-A")})
    assert nights.said() == {3: "A B", 10: "B C"}
    # announced, and tonight is the first run since the opening
    assert nights.known(aug(10)) == {(OPENING, opening(10))}
    assert nights.known(aug(10), INDEX_CHANGES) == {(OPENING, opening(10))}
    assert compositions_at(nights.store.read(INDEX_SNAPSHOTS), nights.clock.at)[aug(10)] == {
        "B", "C"}  # fmt: skip
    nights.page("B C", "10 +C -A")
    assert nights.run(11).status == {"SPX": "good"}
    assert nights.landed == {}


def test_catching_up_names_the_changes_with_their_date(nights):
    nights.page("A B", "10 +C", "11 +D")
    nights.run(7)
    nights.page("A B C D", "10 +C", "11 +D")
    report = nights.run(11)
    assert report.changes == {"SPX": ("+C 2026-08-10", "+D")}
    # Monday's was announced, but a night had no run since: known tonight
    assert nights.known(aug(10)) == {(FETCH, nights.clock.at - timedelta(seconds=1))}


def test_a_quiet_week_gets_one_snapshot(nights):
    nights.page("A B")
    landed = {}
    for day in (3, 4, 5, 6, 7, 10, 11, 12, 13):
        nights.run(day)
        landed[day] = nights.landed.get("index_snapshots", 0)
    assert landed == {3: 2, 11: 2} | dict.fromkeys((4, 5, 6, 7, 10, 12, 13), 0)
    assert nights.said() == {3: "A B", 11: "A B"}
    ((basis, known_at),) = nights.known(aug(11))
    assert basis == FETCH and known_at > at(11)
    assert nights.store.read(INDEX_CHANGES).num_rows == 0


def test_a_store_off_for_two_months_has_no_hole(nights):
    nights.page("A B")
    nights.run(3)
    nights.page("A B C", Change(date(2026, 10, 12), "add", "C"))
    nights.run(utc("2026-10-13T03:30"))
    assert [f"{day:%m-%d}" for day in nights.held()] == ["08-03", "09-02", "10-02", "10-12"]
    # nobody knew on 1 October
    assert len(compositions_at(nights.store.read(INDEX_SNAPSHOTS), utc("2026-10-05T00:00"))) == 1


def test_a_withdrawn_change_is_said(nights):
    nights.page("A B", "10 +C")
    nights.run(7)
    nights.run(10)
    assert nights.said() == {3: "A B", 10: "A B C"}
    nights.page("A B")  # a false row that lived one night
    report = nights.run(11)
    assert (report.status, report.withdrawn) == ({"SPX": "good"}, {"SPX": ("+C 2026-08-10",)})
    assert nights.result.counts["withdrawn"] == 1
    assert nights.said() == {3: "A B", 10: "A B"}
    assert "+C" not in nights.result.line() and nights.detail()["indices"]["SPX"]["withdrawn"]


# --- Wikipedia down, half-updated, vandalised -----------------------------------------------------


@pytest.mark.parametrize("how", [429, 503, 403, httpx.ConnectError("synthetic")])
def test_a_page_refused_leaves_the_archived_one(nights, how):
    """A week without Wikipedia: the change announced before applies on its day, nothing else moves
    and the composition grows old."""
    nights.page("A B", "12 +C -A")
    nights.run(3)
    nights.wiki.down(how)
    for day in (4, 5, 6, 7, 10, 11):
        report = nights.run(day)
        assert report.status == {"SPX": "unavailable"} and nights.landed == {}
        assert nights.result.outcome == "degraded"
        assert nights.result.reasons == ("wikipedia_unavailable",)
    report = nights.run(12)
    assert (report.status, report.changes) == ({"SPX": "unavailable"}, {"SPX": ("+C", "-A")})
    assert nights.said() == {3: "A B", 12: "B C"}
    assert nights.known(aug(12)) == {(OPENING, opening(12))}
    for day in (13, 14, 17, 18, 19, 20, 21, 24, 25):
        nights.run(day)
        assert nights.landed == {}
    assert str(how) not in nights.result.line() and all("page" in p for p in report.problems)
    nights.wiki.down(None)
    nights.page("B C", "12 +C -A")
    assert nights.run(26).status == {"SPX": "good"}
    assert max(nights.held()) == aug(26)


def test_only_one_of_the_two_pages_refused(nights):
    nights.page("A B")
    nights.run(3)
    nights.page("A B C", "4 +C")
    nights.wiki.refuse = {SMALL.changes_title: 503}
    report = nights.run(4)  # the list has C, and nothing says since when
    assert report.status == {"SPX": "conflict"} and nights.landed == {}
    assert nights.result.reasons == ("composition_conflict", "wikipedia_unavailable")
    nights.wiki.refuse = {}
    assert nights.run(5).changes == {"SPX": ("+C 2026-08-04",)}
    ((basis, _),) = nights.known(aug(4))
    assert basis == FETCH


def test_an_emptied_table_leaves_the_page_before_it(nights):
    """A page that cannot be read is not the page of the night: the one before it is."""
    nights.page("A B", "5 +C")
    nights.run(3)
    good = dict(nights.wiki.pages)
    nights.wiki.pages[SMALL.changes_title] = '<table id="changes"></table>'
    nights.wiki.pages[SMALL.members_title] = "<p>I was here</p>"
    assert nights.run(4).status == {"SPX": "unavailable"}
    assert nights.result.reasons == ("wikipedia_unavailable", "wikipedia_page_unusable")
    report = nights.run(5)
    assert (report.status, report.changes) == ({"SPX": "unavailable"}, {"SPX": ("+C",)})
    assert nights.known(aug(5)) == {(OPENING, opening(5))}
    assert len(report.problems) == 2 and "SPX: Wikipedia page" in report.problems[0]
    nights.wiki.pages = good
    assert nights.run(6).status == {"SPX": "list_late"}


def damage(nights: Nights, title: str, newest: int = 0) -> None:
    """Cuts an archived answer by 10 bytes: the last one, or the one ``newest`` places before."""
    folder = nights.archive.put(title, 0, b"", at(1)).parent
    paths = [p for p in sorted(folder.glob("*.bin"), reverse=True) if p.stat().st_size]
    paths[newest].write_bytes(paths[newest].read_bytes()[:-10])


@pytest.mark.parametrize("title", [SMALL.members_title, SMALL.changes_title])
def test_a_damaged_answer_leaves_the_one_before_it(nights, title):
    nights.page("A B", "5 +C")
    nights.run(3)
    nights.run(4)
    damage(nights, title)
    nights.wiki.down()
    report = nights.run(5)
    assert (report.status, report.changes) == ({"SPX": "unavailable"}, {"SPX": ("+C",)})
    assert (report.unusable, nights.said()) == (("SPX",), {3: "A B", 5: "A B C"})
    assert any("corrupted" in problem for problem in report.problems)
    # an older one is of no importance once a good one is there
    nights.wiki.down(None)
    report = nights.run(6)
    assert (report.status, report.unusable) == ({"SPX": "list_late"}, ())


def test_a_damaged_page_of_the_first_build(nights):
    """Built again without the page that proves the history: only what precedes the first published
    date is history, as when it is lost."""
    nights.options["since"] = aug(10)
    nights.page("A B C D", "5 +C", "11 +D")
    nights.run(11)
    damage(nights, SMALL.changes_title)
    nights.run(12, rebuild=True, since=aug(3))
    assert nights.known(aug(5)) == {(OPENING, opening(5))}
    assert nights.said() == {3: "A B", 5: "A B C", 10: "A B C", 11: "A B C D"}


def test_a_moved_page(nights):
    nights.page("A B", "4 +C")
    nights.run(3)
    nights.wiki.moved = {SMALL.changes_title: "S&P 500 component changes"}
    assert nights.run(4).status == {"SPX": "list_late"}
    assert nights.said() == {3: "A B", 4: "A B C"}
    # the redirect itself, not followed, holds no table
    nights.wiki.pages[SMALL.changes_title] = (
        '<div class="mw-parser-output"><div class="redirectMsg"><p>Redirect to:</p></div></div>'
    )
    report = nights.run(5)
    assert (report.status, report.unusable) == ({"SPX": "unavailable"}, ("SPX",))


def test_nothing_to_compute_on(nights):
    nights.page("A B")
    nights.wiki.down()
    report = nights.run(3)
    assert (report.status, nights.landed) == ({"SPX": "error"}, {})
    assert (nights.result.outcome, nights.result.reasons) == (
        "degraded",
        ("wikipedia_unavailable",),
    )
    nights.wiki.down(None)
    assert nights.run(4).status == {"SPX": "good"}
    assert nights.said() == {3: "A B"}


# --- conflicts ------------------------------------------------------------------------------------


def test_a_conflict_is_counted_in_sessions_and_lands_nothing(nights):
    nights.page("A B")
    nights.run(3)
    nights.page("A B X")  # nobody says since when
    counted = []
    for day in (4, 5, 6, 7, 10, 11):
        report = nights.run(day)
        assert report.status == {"SPX": "conflict"} and nights.landed == {}
        counted.append(report.conflict_sessions["SPX"])
    assert counted == [0, 1, 2, 3, 4, 5]
    assert nights.result.outcome == "degraded" and "conflict_sessions=5" in nights.result.line()
    assert nights.detail()["indices"]["SPX"]["differences_with_the_list"] == ["-X"]
    # days without a run, then without Wikipedia: it goes on
    nights.wiki.down()
    assert nights.run(14).conflict_sessions == {"SPX": 8}
    # settled by the page, nothing of the eight days is lost, and nothing is backdated
    nights.wiki.down(None)
    nights.page("A B X", "5 +X")
    report = nights.run(17)
    assert (report.status, report.conflict_sessions) == ({"SPX": "good"}, {"SPX": 0})
    assert nights.said() == {3: "A B", 5: "A B X", 17: "A B X"}
    assert {basis for basis, _ in nights.known(aug(5))} == {FETCH}


def test_a_conflict_is_not_followed_for_ever(nights, monkeypatch):
    """Past 45 days no composition is valid any more: the count stops, and so does the reading of
    an archive that grows every night."""
    nights.page("A B")
    nights.run(3)
    nights.page("A B X")
    counted = [
        nights.run(at(4) + timedelta(days=7 * week)).conflict_sessions["SPX"] for week in range(14)
    ]
    assert counted[:5] == [0, 5, 10, 15, 20] and 25 <= counted[-1] <= 32
    read = []

    def parse(page, rule):
        read.append(page)
        return parse_members(page, rule)

    monkeypatch.setattr(step, "parse_members", parse)
    nights.run(at(4) + timedelta(days=7 * 14))
    assert len(read) <= 9 and nights.said() == {3: "A B"}


def test_a_conflict_of_the_first_build(nights):
    nights.page("A B", "4 +C")  # the list never shows C
    counted = {}
    for day in (4, 5, 6, 7, 10, 11, 12):
        report = nights.run(day)
        counted[day] = report.status["SPX"], report.conflict_sessions["SPX"]
        if report.status["SPX"] in step.BLOCKED:
            assert nights.landed == {}
            shutil.rmtree(nights.root / "landing", ignore_errors=True)
        else:  # tolerated as a late list: forget it, the store stays empty
            nights.store = Tables()
    assert counted[10] == ("list_late", 0)
    assert (counted[11], counted[12]) == (("refused", 0), ("refused", 1))


def test_an_index_in_conflict_does_not_stop_the_other(tmp_path):
    nights = Nights(tmp_path, rules=(SMALL, SMALL_NDX))
    nights.page("A B")
    nights.page("A M", rule=SMALL_NDX)
    nights.run(3)
    nights.page("A B X Y Z Q")
    nights.page("A M N", "4 +N", rule=SMALL_NDX)
    report = nights.run(4)
    assert report.status == {"SPX": "refused", "NDX": "good"}
    assert report.changes == {"NDX": ("+N",)}
    assert nights.said() == {3: "A B"} and nights.said("NDX") == {3: "A M", 4: "A M N"}
    nights.wiki.refuse = {SMALL.members_title: 503, SMALL.changes_title: 503}
    nights.page("A M N O", "4 +N", "5 +O", rule=SMALL_NDX)
    assert nights.run(5).changes == {"NDX": ("+O",)}


def test_a_rename_after_a_conflict(nights):
    """OLD is NEW since the 4th, the same night as another symbol nobody explains: the rename is
    recognised with the list of the last night without a conflict, not with yesterday's."""
    nights.page("A OLD")
    nights.run(3)
    nights.page("A NEW X", same={"NEW": "OLD"})
    assert nights.run(4).status == {"SPX": "conflict"}
    assert nights.run(5).conflict_sessions == {"SPX": 1}
    nights.page("A NEW", same={"NEW": "OLD"})
    report = nights.run(6)
    assert (report.status, report.changes) == ({"SPX": "renamed"}, {"SPX": ("+NEW", "-OLD")})
    assert nights.said() == {3: "A OLD", 6: "A NEW"}
    assert nights.run(7).status == {"SPX": "good"} and nights.landed == {}


@pytest.mark.parametrize("same", [True, False])
def test_a_rename_in_a_list_without_cik(tmp_path, same):
    nights = Nights(tmp_path, rules=(SMALL_NDX,))
    nights.daily("A a 2024-01-02", "OLD old 2024-01-02 2026-08-04",
                 f"NEW {'old' if same else 'other'} 2026-08-04")  # fmt: skip
    nights.page("A OLD", rule=SMALL_NDX)
    nights.run(3)
    nights.page("A NEW", rule=SMALL_NDX)
    assert nights.run(4).status == {"NDX": "renamed" if same else "conflict"}


# --- dates of knowledge: what a past run read never changes ---------------------------------------


def test_the_runs_own_answers_are_not_the_run_before(nights):
    """``last_run`` is read before the pages are asked: else every night would lose the opening."""
    nights.page("A B", "5 +C", "6 +D")
    for day in (3, 4, 5, 6):
        nights.run(day)
    assert nights.known(aug(5)) == {(OPENING, opening(5))}
    assert nights.known(aug(6)) == {(OPENING, opening(6))}


@pytest.mark.parametrize("how", ["transport", "archive", "killed"])
def test_a_run_that_got_no_answer_is_a_run(nights, monkeypatch, how):
    """In the evening of the 5th a run reads the store without C, which a conflict holds up. In the
    night the conflict is settled: C is known then, and the evening's read stays true."""
    nights.page("A B X", "5 +C")
    nights.page("A B", "5 +C")
    nights.run(3)
    nights.page("A B X", "5 +C")
    nights.run(4)
    evening = at(5, 21)
    if how == "killed":  # answers archived, and nothing else

        def killed(*args, **kwargs):
            raise KeyboardInterrupt

        with monkeypatch.context() as patch:
            patch.setattr(step, "first_build", killed)
            patch.setattr(step, "advance", killed)
            patch.setattr(step.Traces, "leave", killed)
            with pytest.raises(KeyboardInterrupt):
                nights.compute(evening)
    else:
        nights.wiki.down(httpx.ConnectError("synthetic"))
        assert nights.run(evening, ask=how == "transport").status == {"SPX": "conflict"}
    said = view(nights.store.read(INDEX_SNAPSHOTS), INDEX_SNAPSHOTS, evening)
    nights.wiki.down(None)
    nights.page("A B C", "5 +C")
    assert nights.run(5).changes == {"SPX": ("+C",)}
    assert {basis for basis, _ in nights.known(aug(5))} == {FETCH}
    assert view(nights.store.read(INDEX_SNAPSHOTS), INDEX_SNAPSHOTS, evening) == said


def test_a_run_on_the_other_index_is_a_run_too(nights):
    """It read a store where this one's entry of the day was not."""
    nights.page("A B", "5 +C")
    nights.page("A M", rule=SMALL_NDX)
    nights.run(3)
    nights.run(4)
    assert nights.run(at(5, 21), rules=(SMALL_NDX,)).status == {"NDX": "good"}
    nights.run(5)
    assert {basis for basis, _ in nights.known(aug(5))} == {FETCH}


def test_a_dry_run_leaves_no_trace(nights):
    nights.page("A B", "5 +C")
    nights.run(3)
    nights.run(4)
    files = sorted(nights.root.rglob("*"))
    report = nights.compute(at(5, 21), write=False)
    assert (report.status, report.changes) == ({"SPX": "list_late"}, {"SPX": ("+C",)})
    assert sorted(nights.root.rglob("*")) == files
    assert nights.wiki.requests == [SMALL.members_title, SMALL.changes_title] * 2
    nights.run(5)
    assert nights.known(aug(5)) == {(OPENING, opening(5))}
    with pytest.raises(ValueError, match="dry run"):
        pipeline.compositions(
            [SMALL], client=object(), archive=nights.archive, snapshots=None, changes=None,
            identifiers=None, published={}, corrections=(), daily_code="massive", since=aug(3),
            now=nights.clock, run_id="r", write=False, landing=None, reports=None,
        )  # fmt: skip


def rebuilt(nights: Nights, prune: str = "") -> dict[datetime, dict]:
    """A history of the 10th on, its entry of the 14th held up by a conflict until the 19th, built
    again from the 3rd. What the store said at the clock of each night, blocked ones included."""
    nights.options["since"] = aug(10)
    reads = {}

    def night(day: int) -> None:
        nights.run(day)
        reads[at(day)] = view(nights.store.read(INDEX_SNAPSHOTS), INDEX_SNAPSHOTS, nights.clock.at)

    nights.page("A B C D", "5 +C", "11 +D", "14 +E")
    for day in (11, 12, 13):
        night(day)
    nights.page("A B C D X", "5 +C", "11 +D", "14 +E")
    for day in (14, 17, 18):
        night(day)
    nights.page("A B C D E", "5 +C", "11 +D", "14 +E")
    folder = nights.root / "archive" / "wikipedia"
    for path in [p for p in folder.rglob("*") if p.is_file()] if prune else ():
        if (path.parent.name == "_runs") == (prune == "runs") or prune == "all":
            path.unlink()
    report = nights.run(19, rebuild=True, since=aug(3))
    assert report.status == {"SPX": "good"}
    return reads


@pytest.mark.parametrize("prune", ["", "runs", "pages", "all"])
def test_a_history_built_again_keeps_what_the_nights_read(nights, prune):
    """``first_fetch`` is the first build's: with this run's, the 14th would be known at its
    opening, and the blocked nights would now read what they did not. When the archive has lost the
    first build, only what is older than the first published date is history."""
    reads = rebuilt(nights, prune)
    assert nights.said() == {
        3: "A B", 5: "A B C", 10: "A B C", 11: "A B C D", 14: "A B C D E"}  # fmt: skip
    assert {basis for basis, _ in nights.known(aug(5))} == {OPENING}
    assert nights.known(aug(5)) == {(OPENING, opening(5))}
    assert {basis for basis, _ in nights.known(aug(14))} == {FETCH}
    for clock, before in reads.items():
        now = view(nights.store.read(INDEX_SNAPSHOTS), INDEX_SNAPSHOTS, clock)
        assert {k: v for k, v in now.items() if k[-1] >= aug(10)} == before, clock
    # nothing is said twice
    nights.run(at(19, 28), rebuild=True, since=aug(3))
    assert nights.landed == {}


def test_a_row_the_first_page_did_not_have_is_no_history(nights):
    """An entry of the 5th added to the page after the first build: built again, it is known today,
    and so is what follows it."""
    nights.options["since"] = aug(10)
    nights.page("A B C")
    nights.run(10)
    nights.page("A B C", "5 +C")
    nights.run(11, rebuild=True, since=aug(3))
    assert nights.said() == {3: "A B", 5: "A B C", 10: "A B C"}
    assert nights.known(aug(3)) == {(OPENING, opening(3))}
    assert {basis for basis, _ in nights.known(aug(5))} == {FETCH}


def test_a_correction_restates_the_past(nights):
    nights.page("A B", "5 +C")
    for day in (3, 4, 5):
        nights.run(day)
    nights.options["corrections"] = (fix(5, "ignore_add", "C"),)
    report = nights.run(6)
    assert report.withdrawn == {"SPX": ("+C 2026-08-05",)}
    snapshots = nights.store.read(INDEX_SNAPSHOTS)
    assert compositions_at(snapshots, at(5, 28))[aug(5)] == {"A", "B", "C"}
    assert compositions_at(snapshots, nights.clock.at)[aug(5)] == {"A", "B"}
    nights.run(7)
    assert nights.landed == {}


def killed_while_landing(nights: Nights, monkeypatch, after: int) -> None:
    """The run dies once ``after`` batches of its rows are in the landing."""
    real, done = pipeline.write_batch, []

    def write(contract, *args, **kwargs):
        if contract is not SOURCES:
            if len(done) == after:
                raise KeyboardInterrupt
            done.append(contract)
        return real(contract, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(pipeline, "write_batch", write)
        with pytest.raises(KeyboardInterrupt):
            nights.compute(at(5))


@pytest.mark.parametrize("after", [0, 1, 2])
@pytest.mark.parametrize("leftovers", ["published", "lost"])
def test_killed_while_landing(nights, monkeypatch, after, leftovers):
    """Whatever was landed, and whether or not the next night finds it: the same compositions,
    changes and links in the end, each once."""
    nights.daily("A a 2024-01-02", "B b 2024-01-02", "C c 2024-01-02")
    nights.page("A B", "5 +C")
    nights.run(3)
    nights.run(4)
    killed_while_landing(nights, monkeypatch, after)
    if leftovers == "published":
        nights.store.publish(nights.landing, nights.clock())
    else:
        shutil.rmtree(nights.landing, ignore_errors=True)
    nights.run(at(5, 28))
    assert nights.said() == {3: "A B", 5: "A B C"}
    assert active(nights.store.read(INDEX_CHANGES)) == {"2026-08-05 add C"}
    links = latest(nights.store.read(INSTRUMENT_IDENTIFIERS), INSTRUMENT_IDENTIFIERS.natural_key)
    assert [r["id_value"] for r in links.to_pylist() if r["source_code"] == "wikipedia"] == [
        "wikipedia:A", "wikipedia:B", "wikipedia:C"]  # fmt: skip
    nights.run(6)
    assert nights.landed == {}


# --- several batches ------------------------------------------------------------------------------


def batches(landing: Path) -> list[pa.Table]:
    """The compositions that wait, in the order they were landed."""
    waiting = landing.glob("index_snapshots_v1/*")
    order = sorted(waiting, key=lambda p: json.loads((p / "batch.json").read_text())["written_at"])
    return [pq.read_table(batch / "data.parquet") for batch in order]


def test_a_history_in_several_batches(tmp_path):
    """The publisher takes the batches of one run and table; no composition is cut, whatever the
    limit, and the store holds what one batch gives."""
    stores = {}
    for limit in (None, 1200, 100):
        root = tmp_path / str(limit)
        root.mkdir()
        nights = Nights(root, Real(root), (SPX, SMALL_NDX), date(2026, 11, 2))
        nights.options["corrections"] = load_corrections()
        nights.wiki.pages[SPX.members_title] = real_page("spx_members.html")
        nights.wiki.pages[SPX.changes_title] = real_page("spx_changes.html")
        nights.page("AAPL MSFT NVDA", rule=SMALL_NDX)
        nights.compute(REPLAY, max_batch_rows=limit)
        waiting = batches(nights.landing)
        days = [set(zip(*(b[c].to_pylist() for c in ("index_code", "valid_date")), strict=True))
                for b in waiting]  # fmt: skip
        assert sum(map(len, days)) == len(set().union(*days)), "a composition is cut"
        assert (len(waiting) > 1) == bool(limit)
        if limit:
            assert all(
                b.num_rows <= limit or len(d) == 1 for b, d in zip(waiting, days, strict=True)
            )
            newest = [max(day for _, day in group) for group in days]
            assert newest == sorted(newest, reverse=True)
        nights.landed = nights.store.publish(nights.landing, nights.clock())
        order = [(name, "ascending") for name in INDEX_SNAPSHOTS.natural_key]
        stores[limit] = nights.store.read(INDEX_SNAPSHOTS).drop_columns("known_at").sort_by(order)
        nights.run(REPLAY + timedelta(minutes=10), max_batch_rows=limit)
        assert nights.landed == {}
    assert stores[None].equals(stores[1200]) and stores[None].equals(stores[100])


@pytest.mark.parametrize("after", [1, 2])
def test_killed_between_two_batches(nights, monkeypatch, after):
    """A first build killed after its newest batch: the store goes on from there, and a history
    built again completes it at its own dates of knowledge."""
    nights.page("A B C D E", "5 +C", "6 +D", "7 +E")
    real, done = pipeline.write_batch, []

    def write(contract, *args, **kwargs):
        if contract is INDEX_SNAPSHOTS:
            if len(done) == after:
                raise KeyboardInterrupt
            done.append(contract)
        return real(contract, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(pipeline, "write_batch", write)
        with pytest.raises(KeyboardInterrupt):
            nights.compute(at(7), max_batch_rows=5)
    nights.store.publish(nights.landing, nights.clock())
    assert nights.said() == dict([(6, "A B C D"), (7, "A B C D E")][-after:])
    # nothing else would ever say it: each later run names what completes it, and stays "ok"
    for day in (10, 11):
        report = nights.run(day)
        assert report.status == {"SPX": "good"}
        assert report.short == {"SPX": aug(8 - after)}
        assert nights.result.outcome == "ok"
        assert "history_cut_short=SPX(--rebuild)" in nights.result.line()
    assert nights.compute(at(11), write=False).short == report.short  # a dry run too
    report = nights.run(11, rebuild=True)
    assert (report.short, "cut_short" in nights.result.line()) == ({}, False)
    assert nights.run(12).short == {}
    assert nights.said() == {3: "A B", 5: "A B C", 6: "A B C D", 7: "A B C D E"}
    for day in (3, 5, 6, 7):
        assert nights.known(aug(day)) == {(OPENING, opening(day))}, day


# --- links ----------------------------------------------------------------------------------------


def test_links_follow_every_index_and_keep_names_private(tmp_path):
    nights = Nights(tmp_path, Real(tmp_path), (SMALL, SMALL_NDX))
    nights.daily("A a 2024-01-02", "B b 2024-01-02", "M m 2024-01-02")
    nights.page("A B QUIET", "5 -LEFT")
    nights.page("A M", rule=SMALL_NDX)
    report = nights.run(6)
    assert (report.unresolved, report.unresolved_today) == (2, ("QUIET",))
    counts = nights.result.counts
    assert (counts["unresolved_members"], counts["unresolved_today"], counts["links"]) == (2, 1, 3)
    for text in (nights.result.line(), str(report), str(nights.result)):
        assert "QUIET" not in text and "LEFT" not in text
    assert [row[0] for row in nights.detail()["unresolved"]] == ["LEFT", "QUIET"]
    # one index only: the links of the other one stay
    nights.run(7, rules=(SMALL,))
    assert nights.landed == {}
    # the daily source maps QUIET: linked without any change of composition
    nights.daily("QUIET quiet 2026-08-07")
    assert nights.run(10).unresolved_today == ()
    assert nights.landed == {"instrument_identifiers": 1}


def test_a_history_that_begins_after_the_first_date(tmp_path):
    """A first date moved back since: the store cannot have what comes before. Moved forward, or a
    first build that begins on it, session or not: nothing to say."""
    nights = Nights(tmp_path, rules=(SMALL, SMALL_NDX), since=aug(8))  # a Saturday
    nights.page("A B")
    nights.page("A M", rule=SMALL_NDX)
    assert nights.run(10, rules=(SMALL,)).short == {}
    nights.run(11, rules=(SMALL_NDX,), since=aug(3))
    assert nights.run(12).short == {}
    assert nights.run(12, since=aug(10)).short == {}
    assert nights.run(13, since=aug(3)).short == {"SPX": aug(8)}
    # said too when a page is refused, or when the two disagree
    nights.wiki.down()
    assert nights.run(14, since=aug(3)).short == {"SPX": aug(8)}
    nights.wiki.down(None)
    nights.page("A B X Y")
    report = nights.run(17, since=aug(3))
    assert (report.status["SPX"], report.short) == ("conflict", {"SPX": aug(8)})


def test_the_members_without_an_instrument_by_year(tmp_path):
    """A store priced since 2026: LEFT was replaced by B before, M has no price at all. A member
    counts once a year and index, however short its stay."""
    nights = Nights(tmp_path, Real(tmp_path), (SMALL, SMALL_NDX), since=date(2024, 11, 4))
    nights.daily("A a 2026-01-02", "B b 2026-01-02")
    turn = date(2025, 3, 3)
    nights.page("A B", Change(turn, "add", "B", "B Inc."), Change(turn, "remove", "LEFT", "Left"))
    nights.page("A M", rule=SMALL_NDX)
    report = nights.compute(at(6))
    assert report.members_by_year == {
        "SPX": {2024: (2, 1), 2025: (3, 1), 2026: (2, 0)},
        "NDX": {2024: (2, 1), 2025: (2, 1), 2026: (2, 1)},
    }
    said = {"2024": {"members": 2, "unresolved": 1}, "2025": {"members": 3, "unresolved": 1},
            "2026": {"members": 2, "unresolved": 0}}  # fmt: skip
    assert nights.detail()["members_by_year"]["SPX"] == said
    # the record of the run has the numbers, never a name; the line has the total only
    record = pipeline.save_piece(nights.root / "reports", nights.result).read_text()
    assert json.loads(record)["by_year"]["SPX"] == said
    assert "LEFT" not in record and "unresolved_members=2" in nights.result.line()
    assert "2025" not in nights.result.line()
    # one index only: the store's other one is counted too, its links are the same rows
    nights.landed = nights.store.publish(nights.landing, nights.clock())
    assert nights.run(7, rules=(SMALL,)).members_by_year == report.members_by_year


def test_links_wait_when_the_rows_of_an_index_are_lost(nights):
    """Without the page's rows, a ticker that changed hands inside the index would be taken for one
    company: the links stay as they were."""
    nights.daily("GAS new 2026-08-05", "A a 2024-01-02")
    nights.page("A GAS", "5 +GAS -GAS")
    report = nights.run(6)
    assert report.unresolved == 1  # the GAS of before the 5th: another company
    # a composition on that day too, for the readers to look the ticker up again
    assert nights.said() == {3: "A GAS", 5: "A GAS"}
    assert nights.known(aug(5)) == {(OPENING, opening(5))}
    nights.run(at(6, 28))
    assert nights.landed == {}
    links = nights.store.read(INSTRUMENT_IDENTIFIERS)
    shutil.rmtree(nights.root / "archive")
    nights.wiki.down()
    report = nights.run(7)
    assert (report.status, report.link_again, nights.landed) == ({"SPX": "error"}, None, {})
    assert nights.store.read(INSTRUMENT_IDENTIFIERS).equals(links)


def readers(nights: Nights, code: str, day: date, at: datetime) -> set[str]:
    """The instruments in the index on ``day``, as open-data-store says at ``at``."""
    spans = membership_intervals(
        nights.store.read(INDEX_SNAPSHOTS),
        latest(nights.store.read(INSTRUMENT_IDENTIFIERS), INSTRUMENT_IDENTIFIERS.natural_key),
        index_code=code,
        as_of=at,
    )
    return {
        r["instrument_id"]
        for r in spans.to_pylist()
        if r["valid_from"] <= day and (r["valid_to"] is None or day < r["valid_to"])
    }


SESSIONS = [aug(day) for day in range(3, 32) if aug(day).weekday() < 5]
SWAP = (fix(12, "rename", "X", "Y"), fix(12, "rename", "Y", "X"))


@pytest.mark.parametrize("how", ["history", "nights", "late"])
@pytest.mark.parametrize("cut", ["row", "correction", "exchange"])
def test_a_ticker_that_changes_company_inside_the_indices(tmp_path, how, cut):
    """On the 12th the ticker X passes from ``old`` to ``new``, in both indices, and neither
    composition changes: a row of the S&P 500 page alone, a correction, or two members that
    exchange their tickers. The readers change company on the day itself, on every session, whether
    the days were built at once, night after night, or the fact was known a week late."""
    nights = Nights(tmp_path, rules=(SMALL, SMALL_NDX))
    swap = cut == "exchange"
    nights.daily("A a 2024-01-02", "X old 2024-01-02 2026-08-12", "X new 2026-08-12",
                 f"Y {'new' if swap else 'y'} 2024-01-02" + " 2026-08-12" * swap,
                 *["Y old 2026-08-12"] * swap)  # fmt: skip
    fact = {"row": ("12 +X -X",), "correction": (), "exchange": ()}[cut]
    fixes = {"row": (), "exchange": (*SWAP, *(replace(c, index_code="NDX") for c in SWAP)),
             "correction": (fix(12, "remove", "X"), fix(12, "add", "X"))}[cut]  # fmt: skip

    def pages(known: bool) -> None:
        nights.page("A X Y", *(fact if known else ()))
        nights.page("X Y", rule=SMALL_NDX)
        nights.options["corrections"] = fixes if known else ()

    ran = SESSIONS if how != "history" else SESSIONS[-1:]
    for day in ran:
        pages(how != "late" or day >= aug(19))
        report = nights.run(day.day)
        assert report.status == {"SPX": "good", "NDX": "good"}, (day, nights.detail())
    now, both = nights.clock.at, {"old", "new"}
    for day in SESSIONS:
        after = day >= aug(12)
        spx = {"a", *both} if swap else {"a", "y", "new" if after else "old"}
        assert readers(nights, "SPX", day, now) == spx, day
        assert readers(nights, "NDX", day, now) == spx - {"a"}, day
    if swap:  # the same two instruments, each under its ticker of the day
        names = latest(
            nights.store.read(INSTRUMENT_IDENTIFIERS), INSTRUMENT_IDENTIFIERS.natural_key
        )
        for day, holder in ((aug(11), "old"), (aug(12), "new")):
            assert resolve(symbol_mappings(names), "wikipedia:X", day) == holder
    assert aug(12) in nights.held("SPX") and aug(12) in nights.held("NDX")
    assert nights.store.read(INDEX_CHANGES).num_rows == 0
    nights.run(now + timedelta(minutes=5))
    assert nights.landed == {}


def test_links_follow_the_last_good_page_during_a_conflict(nights):
    nights.daily("A a 2024-01-02", "B b 2024-01-02")
    nights.page("A B")
    nights.run(4)
    nights.page("A B X", "3 -B", "4 +B")  # a vandal's rows, and a symbol nobody explains
    assert nights.run(5).status == {"SPX": "conflict"}
    assert nights.landed == {}


# --- months of nights -----------------------------------------------------------------------------


def months(tmp_path: Path, seed: int) -> Nights:
    """Seven weeks of runs on an invented index: rows announced or read up to 4 days late, late
    lists, pages refused, unusable or without an answer, nights without a run, a run in the evening
    now and then, a run on the archive only, a history built again. One built while the list had
    lost a member and the page did not say so yet lacks that member; its row then is a conflict,
    until the operator builds it again. The checks know the truth, not the step."""
    dice = random.Random(seed)
    truth, changes = invented(dice)
    truth = {day: composition | {"STAYS"} for day, composition in truth.items()}
    first = min(truth)
    delay = {c: timedelta(dice.choice((-9, -9, -9, 0, 1, 4))) for c in changes}
    list_delay = {d: timedelta(dice.choice((0, 0, 1, 3))) for d in truth}
    nights = Nights(tmp_path, since=first)
    reads: dict[datetime, dict] = {}
    blocked, report = 0, None
    day = first
    while day < date(2026, 9, 14):
        day += timedelta(days=1)
        last = day >= date(2026, 9, 11)  # the end is quiet
        listing = set(truth[first])
        for c in sorted(changes):
            if c.effective + list_delay[c.effective] <= day:
                (listing.add if c.kind == "add" else listing.discard)(c.symbol)
        page = [c for c in changes if c.effective + delay[c] <= day]
        for hours, share in ((21, 0.2), (27.5, 0.85)):
            now = datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(hours=hours)
            nights.page(" ".join(sorted(listing)), *page)
            if dice.random() > share and not (last and hours > 24):
                continue
            nights.wiki.refuse = {}
            options, luck = {}, 1.0 if last else dice.random()
            if last and report and report.status["SPX"] in step.BLOCKED:
                options = {"rebuild": True, "since": first}
            elif luck < 0.1:
                nights.wiki.down(dice.choice((503, httpx.ConnectError("synthetic"))))
            elif luck < 0.15:
                nights.wiki.refuse = {SMALL.changes_title: 429}
            elif luck < 0.2:
                nights.wiki.pages[SMALL.members_title] = "<p>I was here</p>"
            elif luck < 0.25:
                options = {"ask": False}
            elif luck < 0.3 and nights.held():
                options = {"rebuild": True, "since": first}
            report = nights.run(now, **options)
            if report.status["SPX"] in step.BLOCKED:
                blocked += 1
                assert nights.landed == {}
            reads[nights.clock.at] = {
                contract: view(nights.store.read(contract), contract, nights.clock.at)
                for contract in (INDEX_SNAPSHOTS, INDEX_CHANGES)
            }
    assert report.status == {"SPX": "good"} and same_history(nights.held(), truth)
    for clock, seen in reads.items():
        for contract, before in seen.items():
            if seen[INDEX_SNAPSHOTS]:  # nothing published yet: the first build is history
                assert view(nights.store.read(contract), contract, clock) == before, clock
    held = sorted(nights.held())
    assert max((b - a).days for a, b in pairwise(held)) <= step.FILL_DAYS
    assert active(nights.store.read(INDEX_CHANGES)) == {
        f"{d} {kind} {symbol}" for d, kind, symbol in moves(nights.held())
    }
    nights.blocked = blocked
    return nights


def test_months_of_nights(tmp_path):
    done = [months(tmp_path / str(seed), seed) for seed in range(20)]
    assert sum(nights.blocked for nights in done) > 40
    how = [b for n in done for b in n.store.read(INDEX_CHANGES)["known_at_basis"].to_pylist()]
    assert 0.2 < how.count(OPENING) / len(how) < 0.9
