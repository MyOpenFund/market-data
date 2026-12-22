"""The night with ``MOF_DAILY_COMPOSITIONS=wikipedia`` (chantier 7, task 7): fake Wikipedia,
Massive, Tiingo and ntfy, a file-catalogue store.

The index is an ``SPX`` of a few made-up tickers. A night is the run that judges a session, half an
hour after it is due; its clock ticks, as in the container."""

from __future__ import annotations

import dataclasses
import shutil
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from conftest import FIGI, HISTORY, publish
from open_data_store.contracts.standard.market import (
    INDEX_CHANGES,
    INDEX_SNAPSHOTS,
    INSTRUMENT_IDENTIFIERS,
)
from test_run import _aged_symbols, _land, _listed, _report
from wikipedia_pages import UA, Clock, Wikipedia, changes_html, members_html

from market_data import cli, pipeline
from market_data.compositions.pages import INDEX_PAGES, USER_AGENT_ENV, Change, PageArchive
from market_data.compositions.rows import published_compositions
from market_data.daily import compositions
from market_data.daily import run as run_module
from market_data.daily.config import ConfigError, DailyConfig
from market_data.daily.publish import PublishError
from market_data.daily.run import DailyDeps, check

pytestmark = pytest.mark.usefixtures("no_network")

NIGHTS = timedelta(hours=6, minutes=30)  # after the close: 03:30 or 02:30 UTC


@dataclasses.dataclass
class Index:
    """The daily world, its SPX and the Wikipedia that lists it."""

    world: object
    wiki: Wikipedia
    since: date

    def page(self, listing: str, *changes: tuple[date, str]) -> None:
        """What the two pages say from now on: ``(day, "+DDD")``."""
        rule = INDEX_PAGES["SPX"]
        kinds = {"+": "add", "-": "remove"}
        lines = [Change(day, kinds[text[0]], text[1:]) for day, text in changes]
        self.wiki.pages[rule.members_title] = members_html(listing)
        self.wiki.pages[rule.changes_title] = changes_html(lines)

    def config(self, **options) -> DailyConfig:
        options = {
            "compositions": "wikipedia",
            "compositions_since": self.since,
            "verdict_indices": ("SPX",),
        } | options
        return self.world.config(**options)

    def night(self, day: date | None = None, *, write=True, deps=None, clock=None, **options):
        """The night that judges the session ``day`` (the last one due when not given)."""
        w, day = self.world, day or self.world.cal.due[-1]
        clock = clock or Clock(w.cal.close_utc[day] + NIGHTS)
        w.massive.now = clock.at
        archive = PageArchive(w.paths["archive"])
        given = {"now": clock, "wikipedia": lambda: self.wiki.client(archive, clock)}
        # the sessions the real calendar has since the night judged are not there yet
        return run_module.run_daily(
            self.config(**options), w.deps(**(given | (deps or {}))), write=write
        )

    def report(self) -> dict:
        return _report(self.world)

    def held(self) -> dict[date, str]:
        table = self.world.read("index_snapshots")
        table = table.select(INDEX_SNAPSHOTS.schema.names).cast(INDEX_SNAPSHOTS.schema)
        found = published_compositions(table, "SPX")
        return {day: " ".join(sorted(members)) for day, members in found.items()}

    def rows(self) -> dict[str, int]:
        contracts = INDEX_SNAPSHOTS, INDEX_CHANGES, INSTRUMENT_IDENTIFIERS
        return {c.name: self.world.read(c.table_name).num_rows for c in contracts}


@pytest.fixture
def spx(daily_world, monkeypatch) -> Index:
    monkeypatch.setitem(INDEX_PAGES, "SPX", dataclasses.replace(INDEX_PAGES["SPX"], low=1, high=20))
    cal = daily_world.cal
    while cal.close_utc[cal.due[-1]] + NIGHTS + timedelta(hours=2) > datetime.now(UTC):
        cal.due.pop()  # its night is still to come: nothing may be known in the future
    index = Index(daily_world, Wikipedia(), cal.due[-20])
    index.page("AAA BBB CCC")
    return index


def priced(index: Index, sessions: int = 2) -> None:
    """The Massive catch-up up to ``sessions - 1`` sessions before the last one due."""
    index.world.catch_up(index.world.cal.due[-sessions])


# --- the members of the day -----------------------------------------------------------------------


@pytest.mark.parametrize("to_fetch", [True, False])
def test_the_new_member_of_the_day_is_judged_the_same_night(spx, to_fetch):
    """DDD enters today, announced, and the list does not have it yet. A store that has never seen
    Wikipedia, with prices to fetch or not."""
    w, today = spx.world, spx.world.cal.due[-1]
    priced(spx, 2 if to_fetch else 1)
    spx.page("AAA BBB CCC", (today, "+DDD"))
    result = spx.night()
    report = spx.report()
    assert (result.outcome, result.exit_code) == ("ok", 0), report
    assert report["sessions_done"] == ([today.isoformat()] if to_fetch else [])
    assert report["composition_status"] == {"SPX": "list_late"}
    assert report["composition_changes"] == {"SPX": ["+DDD"]}
    assert report["compositions"] == {"SPX": today.isoformat()}
    assert (report["notes"], report["members_unresolved"]) == (["tiingo_quota_persistence_off"], 0)
    assert report["counts_by_session"][today.isoformat()]["ok"] == 4
    assert report["precedence"]["snapshots"] == ["my_export", "massive", "tiingo", "wikipedia"]
    assert report["calls"]["wikipedia"] == 2 and len(spx.wiki.requests) == 2
    assert w.ntfy.sent == [{"title": "market-data: ok", "priority": "min", "body": "ok\nSPX +DDD"}]
    assert len(w.dumps()) == 1 and not w.landed()
    markdown = result.report_paths[1].read_text()
    assert "- Compositions: SPX list_late +DDD" in markdown


def test_the_new_member_without_a_price_degrades(spx):
    """No price of its first day: nothing says yet which instrument the ticker is on that day."""
    w, today = spx.world, spx.world.cal.due[-1]
    priced(spx)
    spx.page("AAA BBB CCC", (today, "+DDD"))
    w.massive.absent, w.tiingo.unknown = {"DDD": today}, {"DDD"}
    assert spx.night().exit_code == 3
    assert spx.report()["reasons"] == ["members_unresolved"]
    assert spx.report()["members_unresolved"] == 1
    assert w.ntfy.sent[-1]["body"].endswith("\nSPX +DDD")


def test_the_same_night_twice(spx):
    priced(spx)
    spx.page("AAA BBB CCC", (spx.world.cal.due[-1], "+DDD"))
    assert spx.night().exit_code == 0
    rows, dumps = spx.rows(), spx.world.dumps()
    later = Clock(spx.world.cal.close_utc[spx.world.cal.due[-1]] + NIGHTS + timedelta(hours=1))
    assert spx.night(clock=later).exit_code == 0
    assert spx.rows() == rows and spx.world.dumps() == dumps
    assert spx.report()["composition_changes"] == {"SPX": ["+DDD"]}


# --- Wikipedia down, late, wrong ------------------------------------------------------------------


def test_a_week_without_wikipedia(spx):
    """The entry announced before applies on its day from the archived page; the nights are ok."""
    due = spx.world.cal.due
    priced(spx, 10)
    spx.page("AAA BBB CCC", (due[-3], "+DDD"))
    assert spx.night(due[-9]).exit_code == 0
    spx.wiki.down(httpx.ConnectError("synthetic"))
    for day in due[-8:-1]:
        result = spx.night(day)
        report = spx.report()
        assert (result.outcome, result.exit_code) == ("ok", 0), (day, report)
        assert report["composition_status"] == {"SPX": "unavailable"}
        assert "wikipedia_unavailable" in report["notes"]
        members = 4 if day >= due[-3] else 3
        assert report["counts_by_session"][day.isoformat()]["ok"] == members, day
    assert spx.held()[due[-3]] == "AAA BBB CCC DDD" and max(spx.held()) == due[-3]
    bodies = [message["body"] for message in spx.world.ntfy.sent]
    assert bodies == ["ok"] * 6 + ["ok\nSPX +DDD", "ok"]


def test_a_conflict_degrades_when_it_lasts(spx):
    """Five sessions after its first one it is a note; at the sixth it degrades (M1)."""
    due = spx.world.cal.due
    priced(spx, 10)
    assert spx.night(due[-9]).exit_code == 0
    before = spx.rows()
    spx.page("AAA BBB CCC DDD")  # nobody says since when
    for n, day in enumerate(due[-8:]):
        result = spx.night(day)
        report = spx.report()
        assert report["composition_status"] == {"SPX": "conflict"}
        assert "composition_conflict" in report["notes"]
        lasting = n > 5
        assert result.exit_code == (3 if lasting else 0), (n, report)
        assert report["reasons"] == (["composition_conflict"] if lasting else [])
        body = spx.world.ntfy.sent[-1]["body"]
        assert ("reasons: composition_conflict" in body) == lasting
    assert spx.rows()["index_snapshots"] == before["index_snapshots"]
    assert spx.rows()["index_changes"] == before["index_changes"]


def test_a_withdrawn_entry_is_said(spx):
    due = spx.world.cal.due
    priced(spx, 3)
    spx.page("AAA BBB CCC", (due[-2], "+DDD"))
    assert spx.night(due[-2]).exit_code == 0
    spx.page("AAA BBB CCC")
    assert spx.night(due[-1]).exit_code == 0
    report = spx.report()
    assert "composition_withdrawn_SPX_1" in report["notes"]
    said = f"SPX withdrawn +DDD {due[-2]}"
    assert spx.world.ntfy.sent[-1]["body"] == f"ok\n{said}"
    assert spx.night(due[-1], ntfy_max_names=0).exit_code == 0


def test_a_history_cut_short_is_said_every_night(spx):
    """A first build killed on its way leaves its newest dates; the nights that follow are good."""
    due = spx.world.cal.due
    priced(spx, 3)
    assert spx.night(due[-2]).exit_code == 0
    assert not [note for note in spx.report()["notes"] if "cut_short" in note]
    result = spx.night(due[-1], compositions_since=due[-40])
    report = spx.report()
    assert (result.outcome, report["composition_status"]) == ("ok", {"SPX": "good"})
    assert "composition_history_cut_short_SPX_see_rebuild" in report["notes"]
    line = next(step for step in report["steps"] if step.startswith("compositions: "))
    assert "history_cut_short=SPX(--rebuild)" in line
    assert "composition_history_cut_short_SPX_see_rebuild" in result.report_paths[1].read_text()


def test_no_name_in_the_notification_when_it_must_not_have_any(spx):
    priced(spx)
    spx.page("AAA BBB CCC", (spx.world.cal.due[-1], "+DDD"))
    assert spx.night(ntfy_max_names=0).exit_code == 0
    assert spx.world.ntfy.sent[-1]["body"] == "ok\nSPX 1 change(s)"


def test_an_unusable_page_on_the_first_night(spx):
    """Nothing to say of the index yet: a note; the night has no member to judge, and says it."""
    priced(spx)
    spx.wiki.pages[INDEX_PAGES["SPX"].members_title] = "<p>I was here</p>"
    result = spx.night()
    report = spx.report()
    assert (result.exit_code, report["error"]) == (3, None)
    assert report["composition_status"] == {"SPX": "error"}
    assert {"wikipedia_unavailable", "wikipedia_page_unusable"} <= set(report["notes"])
    assert report["reasons"] == ["composition_stale", "no_members"]
    assert report["sessions_done"] == [spx.world.cal.due[-1].isoformat()]


def test_an_unusable_page_is_said_on_an_ok_night(spx):
    """Its layout changed, or someone emptied it: worth a look, unlike a page refused."""
    due = spx.world.cal.due
    priced(spx, 3)
    assert spx.night(due[-2]).exit_code == 0
    spx.wiki.pages[INDEX_PAGES["SPX"].changes_title] = "<p>I was here</p>"
    result = spx.night(due[-1])
    assert (result.outcome, spx.report()["composition_status"]) == ("ok", {"SPX": "unavailable"})
    assert "wikipedia_page_unusable" in spx.report()["notes"]
    message = {"title": "market-data: ok", "priority": "min", "body": "ok\nSPX page unusable"}
    assert spx.world.ntfy.sent[-1] == message


# --- a failure nobody expected --------------------------------------------------------------------


def _bug(*args, **kwargs):
    raise KeyError("synthetic /private/path detail")


def _degraded_by_the_step(index: Index, result, day: date, *others: str) -> dict:
    """The night fetched, published and judged its prices, and says that the step failed."""
    report = index.report()
    assert (result.outcome, result.exit_code) == ("degraded", 3), report
    assert (report["error"], report["reasons"]) == (None, ["composition_error", *others])
    assert "composition_error" in report["notes"]
    said = "compositions: degraded source=wikipedia error=KeyError reasons=composition_error"
    assert report["steps"].count(said) == 1
    assert "/private/path" not in str(report) + result.line
    assert report["sessions_done"] == [day.isoformat()]
    prices = index.world.read("prices")
    assert prices.filter(pc.equal(prices["valid_date"], day)).num_rows == 4
    assert not index.world.landed()
    sent = index.world.ntfy.sent[-1]
    assert sent["priority"] == "high" and "reasons: composition_error" in sent["body"]
    assert report["counts_by_session"][day.isoformat()]["ok"] == 3  # AAA, BBB, CCC
    return report


@pytest.mark.parametrize("where", ["read", "work out", "after landing", "client"])
def test_a_bug_in_the_step_does_not_stop_the_night(spx, monkeypatch, where):
    """Wherever it fails, the members are those published so far, and the prices are there."""
    from market_data.compositions import step

    due = spx.world.cal.due
    priced(spx, 3)
    assert spx.night(due[-2]).exit_code == 0
    spx.page("AAA BBB CCC", (due[-1], "+DDD"))
    deps = {"wikipedia": _bug} if where == "client" else {}
    with monkeypatch.context() as patch:
        if where == "read":
            patch.setattr(compositions, "published_sources", _bug)
        elif where == "work out":
            patch.setattr(step, "change_rows", _bug)
        elif where == "after landing":
            patch.setattr(pipeline, "CompositionReport", _bug)
        result = spx.night(due[-1], deps=deps)
    # what it had landed is published by the night: DDD is a member, and not linked yet
    others = ["members_unresolved"] if where == "after landing" else []
    report = _degraded_by_the_step(spx, result, due[-1], *others)
    assert report["composition_status"] == {}
    # the next run: nothing to repair by hand
    again = Clock(spx.world.cal.close_utc[due[-1]] + NIGHTS + timedelta(hours=1))
    assert spx.night(due[-1], clock=again).exit_code == 0
    assert spx.held()[due[-1]] == "AAA BBB CCC DDD"


@pytest.mark.parametrize("where", ["links", "comparison"])
def test_a_bug_after_the_step_does_not_stop_the_night(spx, monkeypatch, where):
    day = spx.world.cal.due[-1]
    priced(spx)
    if where == "links":
        monkeypatch.setattr(compositions.CompositionStep, "link_again", _bug)
    else:
        monkeypatch.setattr(compositions, "differences", _bug)
    report = _degraded_by_the_step(spx, spx.night(), day)
    assert report["composition_status"] == {"SPX": "good"}


def test_a_damaged_archive_does_not_stop_the_night(spx):
    """One archived answer cut by ten bytes: the page before it, and the prices."""
    due = spx.world.cal.due
    priced(spx, 4)
    assert spx.night(due[-3]).exit_code == 0
    assert spx.night(due[-2]).exit_code == 0
    folder = spx.world.paths["archive"] / "wikipedia"
    for title in {path.parent for path in folder.glob("*/*.bin")}:
        newest = max(title.glob("*.bin"))
        newest.write_bytes(newest.read_bytes()[:-10])
    spx.wiki.down()
    result = spx.night(due[-1])
    assert (result.outcome, spx.report()["composition_status"]) == ("ok", {"SPX": "unavailable"})
    assert spx.report()["sessions_done"] == [due[-1].isoformat()]


# --- the container killed -------------------------------------------------------------------------


def test_killed_between_landing_and_publishing(spx, monkeypatch):
    """The next night publishes what waits, and works nothing out twice."""
    w, due = spx.world, spx.world.cal.due
    priced(spx, 3)
    spx.page("AAA BBB CCC", (due[-2], "+DDD"))
    assert spx.night(due[-3]).exit_code == 0

    def killed(cfg, **kw):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(run_module, "publish_market", killed)
        with pytest.raises(KeyboardInterrupt):
            spx.night(due[-2])
    assert {p.parent.name for p in w.landed()} == {"index_changes_v1", "index_snapshots_v1"}
    assert spx.night(due[-1]).exit_code == 0
    assert not w.landed()
    table = w.read("index_snapshots")
    keys = [tuple(r[k] for k in INDEX_SNAPSHOTS.natural_key) for r in table.to_pylist()]
    assert len(keys) == len(set(keys))
    with_vintages = _vintages(w, "index_snapshots")
    assert with_vintages == table.num_rows  # no row was landed a second time
    assert spx.held()[due[-2]] == "AAA BBB CCC DDD"
    assert w.read("index_changes").num_rows == 1


def _vintages(world, table: str) -> int:
    from open_data_store.reader import Store

    with Store.open(world.cfg) as store:
        return store.read_asof(table, datetime.now(UTC), vintages=True).num_rows


def test_a_publication_that_fails_is_an_error(spx, monkeypatch):
    priced(spx)

    def busy(cfg, **kw):
        raise PublishError("publisher lock still busy after 0 retries")

    with monkeypatch.context() as patch:
        patch.setattr(run_module, "publish_market", busy)
        assert spx.night().exit_code == 1
    report = spx.report()
    assert (report["error"], report["sessions_done"]) == ("PublishError", [])
    assert spx.world.massive.grouped() == []  # nothing else was started
    assert spx.night().exit_code == 0


# --- the operator's own compositions --------------------------------------------------------------


def _export(world, day: date, tickers: str, before: date) -> None:
    """A file composition of the index on ``day``, loaded and published the evening before the
    night of ``before``."""
    ids = world.read("instrument_identifiers").to_pylist()
    loaded = world.cal.close_utc[before]
    stamp = {"known_at": loaded, "known_at_kind": "collected", "known_at_basis": "load_time",
             "source_code": HISTORY, "source_doc_id": None}  # fmt: skip
    links = [
        stamp | {"instrument_id": world.instrument_of(t), "id_scheme": "source_symbol",
                 "id_value": f"{HISTORY}:{t}", "valid_date": date(2020, 1, 2), "valid_to": None,
                 "link_reason": None}
        for t in tickers.split()
    ]  # fmt: skip
    known = {r["id_value"] for r in ids}
    if new := [r for r in links if r["id_value"] not in known]:
        _land(world, INSTRUMENT_IDENTIFIERS, new)
    _land(
        world,
        INDEX_SNAPSHOTS,
        [
            stamp | {"index_code": "SPX", "source_symbol": t, "valid_date": day, "weight": 0.5,
                     "snapshot_size": len(tickers.split()), "is_member": True}
            for t in tickers.split()
        ],
    )  # fmt: skip


def _members(index: Index, day: date) -> set[str]:
    """The tickers judged that day, as the last night saw them."""
    from market_data.daily import _steps

    w, config = index.world, index.config()
    now = datetime.now(UTC)
    view = _steps.read_store(w.cfg, now, _steps.read_window(config, now), ("SPX",))
    order = index.report()["precedence"]["snapshots"]
    table = _steps.members(view, config, as_of=now, snapshot_precedence=order, daily_code="massive")
    names = {w.instrument_of(t): t for t in FIGI}
    return {
        names[r["instrument_id"]]
        for r in table.to_pylist()
        if r["valid_from"] <= day and (r["valid_to"] is None or day < r["valid_to"])
    }


def test_the_operators_compositions_win_on_their_dates(spx):
    """October is his, Wikipedia goes on from the first session after it; then he loads November:
    his on its own day, Wikipedia again at its next date. The report counts what differs."""
    due = spx.world.cal.due
    october, start, november = due[-14], due[-13], due[-3]
    spx.since = start
    priced(spx, 9)
    _export(spx.world, october, "AAA BBB DDD", due[-8])
    spx.page("AAA BBB CCC DDD", (due[-10], "+DDD"))
    assert spx.night(due[-8]).exit_code == 0
    # his until the first Wikipedia date, whatever Wikipedia says of the days before
    assert _members(spx, october) == {"AAA", "BBB", "DDD"}
    assert _members(spx, start) == {"AAA", "BBB", "CCC"}
    assert _members(spx, due[-10]) == {"AAA", "BBB", "CCC", "DDD"}
    assert "composition_differs_SPX_2" in spx.report()["notes"]  # on ``start``: CCC and DDD

    for day in due[-7:-2]:
        assert spx.night(day).exit_code == 0
    _export(spx.world, november, "AAA BBB DDD", due[-2])
    spx.page("AAA BBB CCC DDD", (due[-10], "+DDD"), (due[-2], "-AAA"))
    assert spx.night(due[-2]).exit_code == 0
    assert _members(spx, due[-4]) == {"AAA", "BBB", "CCC", "DDD"}
    assert _members(spx, november) == {"AAA", "BBB", "DDD"}
    assert _members(spx, due[-2]) == {"BBB", "CCC", "DDD"}
    assert "composition_differs_SPX_1" in spx.report()["notes"]  # CCC, on his date
    _export(spx.world, due[-2], "BBB CCC DDD", due[-1])
    assert spx.night(due[-1]).exit_code == 0
    assert not [n for n in spx.report()["notes"] if n.startswith("composition_differs")]


def test_an_export_left_in_the_landing_is_published_first(spx, monkeypatch):
    """Loaded by hand and never published: the night publishes it before it works anything out (it
    would otherwise wait next to the step's own rows)."""
    w = spx.world
    priced(spx)
    seen = []
    real = pipeline.compositions

    def spy(*args, **kw):
        seen.append([p.parent.name for p in w.landed()])
        return real(*args, **kw)

    monkeypatch.setattr(pipeline, "compositions", spy)
    shutil.rmtree(w.cfg.landing, ignore_errors=True)
    assert cli.main(["load-history", "--dir", str(w.paths["export"]), "--write"]) == 0
    rows = [r for r in w.read("index_snapshots").to_pylist()][:1]
    names = INDEX_SNAPSHOTS.schema.names
    new = {**{n: rows[0][n] for n in names}, "valid_date": w.cal.due[-3],
           "known_at": datetime.now(UTC)}  # fmt: skip
    pipeline.land(
        [(INDEX_SNAPSHOTS, pa.Table.from_pylist([new], schema=INDEX_SNAPSHOTS.schema))],
        landing=w.cfg.landing, run_id="by-hand", published=_sources(w),
    )  # fmt: skip
    assert "index_snapshots_v1" in {p.parent.name for p in w.landed()}
    assert spx.night().exit_code == 0
    assert "index_snapshots_v1" not in seen[0] and "instrument_identifiers_v1" not in seen[0]


def _sources(world) -> dict:
    from open_data_store.reader import Store
    from open_data_store.sources import published_sources

    with Store.open(world.cfg) as store:
        return published_sources(store)


# --- instruments ----------------------------------------------------------------------------------


def test_a_member_mapped_tonight_is_linked_tonight(spx):
    """EEE, a member for days, is listed by the daily source since today."""
    w, due = spx.world, spx.world.cal.due
    priced(spx)
    spx.page("AAA BBB EEE")
    w.massive.extra = ["EEE"]
    w.massive.active = [*_listed(), {"ticker": "EEE", "composite_figi": "BBG000SYNE05"}]
    aged = _aged_symbols(w)
    result = spx.night(deps={"archive": aged.archive})
    report = spx.report()
    assert report["members_unresolved"] == 0, report["steps"]
    assert "land: ok source=wikipedia identifiers=1" in report["steps"]
    ids = w.read("instrument_identifiers")
    mine = ids.filter(pc.equal(ids["source_code"], "wikipedia")).to_pylist()
    assert {r["id_value"] for r in mine} == {"wikipedia:AAA", "wikipedia:BBB", "wikipedia:EEE"}
    assert report["counts_by_session"][due[-1].isoformat()]["ok"] == 3
    assert "EEE" not in " ".join(report["steps"]) and result.outcome in ("ok", "degraded")


def test_an_unresolved_member_is_asked_first(spx, fake_figi):
    """Tickers without instrument: OpenFIGI's jobs kept for members include those of the index."""
    w = spx.world
    priced(spx)
    extra = [f"X{n:02d}" for n in range(10, 40)]
    spx.page("AAA BBB EEE")
    w.massive.extra = [*extra, "EEE"]
    client = fake_figi(refuse={*extra, "EEE"})
    spx.night(deps={"openfigi": lambda: client}, openfigi_max_jobs=2)
    assert "EEE" in client.sent[0] and len(client.sent[0]) == 2


# --- settings -------------------------------------------------------------------------------------

ON = {"MOF_DAILY_COMPOSITIONS": "wikipedia", USER_AGENT_ENV: UA}


def test_settings():
    config = DailyConfig.from_env({})
    assert config.compositions == "off" and config.composition_errors() == []
    assert config.compositions_since == date(2015, 1, 1)
    limits = config.compositions_lag_sessions, config.compositions_conflict_sessions
    assert (limits, config.compositions_refresh_days) == ((5, 5), 7)
    assert config.compositions_corrections is None
    config = DailyConfig.from_env(ON | {"MOF_COMPOSITIONS_SINCE": "2026-11-02"})
    assert (config.compositions, config.compositions_since) == ("wikipedia", date(2026, 11, 2))
    assert UA not in repr(config)


@pytest.mark.parametrize(
    ("env", "said"),
    [
        ({"MOF_DAILY_SNAPSHOT_PRECEDENCE": "my_export"}, "must include wikipedia"),
        ({USER_AGENT_ENV: " "}, f"{USER_AGENT_ENV} is not set"),
        ({USER_AGENT_ENV: "bad\nagent"}, f"{USER_AGENT_ENV} must be printable"),
        ({"MOF_DAILY_VERDICT_INDICES": "IDX1"}, "SPX and NDX"),
        ({"MOF_DAILY_COMPOSITIONS": "yes"}, "MOF_DAILY_COMPOSITIONS: must be off or wikipedia"),
        ({"MOF_COMPOSITIONS_SINCE": "20261102"}, "MOF_COMPOSITIONS_SINCE: must be a date"),
        ({"MOF_COMPOSITIONS_REFRESH_DAYS": "31"}, "MOF_COMPOSITIONS_REFRESH_DAYS: must be"),
        ({"MOF_COMPOSITIONS_CONFLICT_SESSIONS": "-1"}, "MOF_COMPOSITIONS_CONFLICT_SESSIONS"),
    ],
)
def test_settings_refused(env, said):
    with pytest.raises(ConfigError, match=said) as refused:
        DailyConfig.from_env(ON | env)
    assert "bad\nagent" not in str(refused.value)
    if "COMPOSITIONS" not in next(iter(env)):  # of no importance while the step is off
        DailyConfig.from_env({k: v for k, v in env.items() if v.strip()})


def test_a_precedence_that_ignores_wikipedia_is_refused_before_any_request(spx):
    priced(spx)
    for write in (True, False):
        result = spx.night(write=write, snapshot_precedence=("my_export",))
        assert result.exit_code == 1 and "must include wikipedia" in result.line
    assert spx.wiki.requests == [] and spx.world.massive.requests == []
    assert spx.night(snapshot_precedence=("my_export", "wikipedia")).exit_code == 0
    assert spx.report()["precedence"]["snapshots"] == ["my_export", "wikipedia"]


def test_a_wrong_corrections_file_is_refused_before_any_request(spx, tmp_path):
    priced(spx)
    path = tmp_path / "fixes.csv"
    result = spx.night(compositions_corrections=path)
    assert "MOF_COMPOSITIONS_CORRECTIONS: not read" in result.line
    path.write_text("index_code,effective,action\n")
    result = spx.night(compositions_corrections=path)
    assert (result.exit_code, spx.report()["error"]) == (1, "ConfigError")
    assert "the columns must be" in result.line
    assert spx.wiki.requests == [] and not spx.world.landed()


def test_a_first_date_to_come_is_refused(spx):
    priced(spx)
    tomorrow = datetime.now(UTC).date() + timedelta(days=1)
    result = spx.night(compositions_since=tomorrow)
    assert result.exit_code == 1 and "MOF_COMPOSITIONS_SINCE" in result.line
    assert spx.wiki.requests == []


def test_the_night_refuses_what_it_could_not_publish(spx, monkeypatch):
    """Contracts of the compositions not approved in an older store: said before any request, and
    by ``--check``."""
    from open_data_store import publisher

    w = spx.world
    priced(spx)
    con = publisher.publish.connect(w.cfg, read_only=False)
    con.execute("DELETE FROM lake.ref.contracts WHERE name = 'index_changes'")
    con.close()
    for name in ("MASSIVE_API_KEY", "TIINGO_API_KEY"):
        monkeypatch.setenv(name, "synthetic")
    monkeypatch.setenv(USER_AGENT_ENV, UA)
    assert check(w.config(), w.deps()) == []  # the step off: of no importance
    problems = check(spx.config(), w.deps())
    assert problems == ["compositions: contracts not approved in the catalogue: index_changes_v1"]
    result = spx.night()
    assert result.exit_code == 1 and "index_changes_v1" in result.line
    assert spx.wiki.requests == [] and not w.landed()


def test_check_says_what_the_night_would_refuse(spx, monkeypatch, tmp_path):
    w = spx.world
    priced(spx)
    for name in ("MASSIVE_API_KEY", "TIINGO_API_KEY"):
        monkeypatch.setenv(name, "synthetic")
    monkeypatch.delenv(USER_AGENT_ENV, raising=False)
    config = spx.config(
        snapshot_precedence=("my_export",), compositions_corrections=tmp_path / "none.csv"
    )
    problems = check(config, w.deps())
    assert len(problems) == 3 and all(
        any(var in problem for problem in problems)
        for var in ("SNAPSHOT_PRECEDENCE", USER_AGENT_ENV, "COMPOSITIONS_CORRECTIONS")
    )
    monkeypatch.setenv(USER_AGENT_ENV, UA)
    assert check(spx.config(), w.deps()) == [] and spx.wiki.requests == []


def test_the_production_client_reads_its_agent_when_it_is_needed(tmp_path):
    env = {
        "MOF_MARKET_REPORTS": str(tmp_path / "reports"),
        "MOF_MARKET_ARCHIVE": str(tmp_path / "archive"),
        "OPEN_DATA_STORE_DATA_ROOT": str(tmp_path / "store"),
        "OPEN_DATA_STORE_CATALOG": str(tmp_path / "meta.ducklake"),
    }
    with pytest.raises(ValueError, match=USER_AGENT_ENV):
        DailyDeps.from_env(env).wikipedia()
    client = DailyDeps.from_env(env | {USER_AGENT_ENV: UA}).wikipedia()
    assert client.archive.root == tmp_path / "archive"
    client.close()


# --- dry run, step off ----------------------------------------------------------------------------


def test_a_dry_run_asks_nothing(spx):
    w = spx.world
    priced(spx)
    files = sorted(w.paths["archive"].rglob("*"))
    result = spx.night(write=False)
    assert result.exit_code == 3 and "dry run" in result.line  # no member yet: it says so
    assert spx.wiki.requests == [] and not w.landed() and w.reports() == []
    assert sorted(w.paths["archive"].rglob("*")) == files


def test_off_changes_nothing(daily_world, monkeypatch):
    """The step off, by default: Wikipedia is never reached, the compositions that wait in the
    landing stay there, and the report has its two keys empty."""
    w = daily_world
    w.catch_up(w.cal.due[-2])
    row = w.read("index_snapshots").select(INDEX_SNAPSHOTS.schema.names).to_pylist()[0]
    row |= {"known_at": datetime.now(UTC)}
    pipeline.land(
        [(INDEX_SNAPSHOTS, pa.Table.from_pylist([row], schema=INDEX_SNAPSHOTS.schema))],
        landing=w.cfg.landing, run_id="by-hand", published=_sources(w),
    )  # fmt: skip

    def never(*args, **kw):
        raise AssertionError("the step is off")

    monkeypatch.setattr(pipeline, "compositions", never)
    calls = []
    clock = Clock(datetime.now(UTC))
    deps = w.deps(wikipedia=never, now=lambda: calls.append(1) or clock())
    assert w.run(deps=deps).exit_code == 0
    report = _report(w)
    assert (report["composition_status"], report["composition_changes"]) == ({}, {})
    assert report["foreign_pending"] == 1
    assert [p.parent.name for p in w.landed()] == ["index_snapshots_v1"]
    assert report["precedence"]["snapshots"] == ["my_export", "massive", "tiingo"]
    assert "wikipedia" not in str(report) and w.ntfy.sent[-1]["body"] == "ok"
    assert not (Path(w.paths["archive"]) / "wikipedia").exists()
    assert len(calls) == 1  # the clock is read once, as before
    publish(w.cfg)
