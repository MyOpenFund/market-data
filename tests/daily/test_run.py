"""The daily run end to end: fake Massive, Tiingo and ntfy transports, a file-catalogue store.

Every name, FIGI and price is made up (``conftest.daily_world``). No real network call is made:
``no_network`` makes any real HTTP transport raise."""

from __future__ import annotations

import csv
from collections import Counter
from datetime import UTC, date, datetime, time, timedelta
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import httpx
import pyarrow.compute as pc
import pytest
from conftest import FIGI, PUBLICATION_DELAY

from market_data.daily import run as run_module
from market_data.daily.config import DailyConfig
from market_data.daily.publish import PublishError
from market_data.daily.report import write_daily_report
from market_data.daily.run import run_daily

pytestmark = pytest.mark.usefixtures("no_network")


def _report(world) -> dict:
    reports = world.reports()
    assert reports, "no daily report written"
    return reports[-1]


def _no_duplicate_prices(world) -> None:
    prices = world.read("prices").to_pylist()
    keys = Counter((r["source_code"], r["source_symbol"], r["valid_date"]) for r in prices)
    assert max(keys.values()) == 1


def test_first_night_ok(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    result = w.run()
    assert (result.outcome, result.exit_code) == ("ok", 0)
    report = _report(w)
    assert report["outcome"] == "ok" and report["error"] is None
    assert report["sessions_done"] == [w.cal.due[-1].isoformat()]
    assert report["counts"]["ok"] > 0 and report["gaps"] == []
    assert report["precedence"]["prices"][:2] == ["my_export", "massive"]
    assert report["ntfy"] == "sent"
    assert [m["priority"] for m in w.ntfy.sent] == ["min"]
    assert len(w.dumps()) == 1
    assert len(w.massive.grouped()) == 1
    assert w.tiingo.requests == []
    assert [p.name for p in result.report_paths] == [
        p.name for p in sorted(w.paths["reports"].glob("daily-*-report.*"))
    ]
    prices = w.read("prices")
    newest = prices.filter(pc.equal(prices["valid_date"], w.cal.due[-1]))
    assert newest.num_rows == 4  # every member priced by Massive on the new session
    _no_duplicate_prices(w)


def test_skipped_night_catches_up(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-3])
    result = w.run()
    assert result.exit_code == 0
    assert len(w.massive.grouped()) == 2
    report = _report(w)
    assert report["sessions_done"] == [d.isoformat() for d in w.cal.due[-2:]]
    assert report["calls"]["massive"] >= 2
    prices = w.read("prices")
    for day in w.cal.due[-2:]:
        assert prices.filter(pc.equal(prices["valid_date"], day)).num_rows == 4


def test_empty_then_published(daily_world):
    w = daily_world
    s1, s2 = w.cal.due[-2], w.cal.due[-1]
    w.catch_up(w.cal.due[-3])
    w.massive.empty_days = {s1}
    # night 1: only s1 is due, Massive answers empty -> within grace, still to do
    night1 = w.run(publication_delay=w.cal.delay_until(s1))
    assert (night1.outcome, night1.exit_code) == ("ok", 0)
    report = _report(w)
    assert report["sessions_done"] == [] and report["counts"]["session_not_published"] == 4
    # night 2: s1 answered now, s2 due too -> both published
    w.massive.empty_days = set()
    w.massive.requests.clear()
    night2 = w.run()
    assert night2.exit_code == 0
    assert sorted(p.rsplit("/", 1)[1] for p in w.massive.grouped()) == [
        s1.isoformat(),
        s2.isoformat(),
    ]
    prices = w.read("prices")
    for day in (s1, s2):
        assert prices.filter(pc.equal(prices["valid_date"], day)).num_rows == 4


def test_empty_beyond_grace_degrades(daily_world):
    w = daily_world
    s1 = w.cal.due[-2]
    w.catch_up(w.cal.due[-3])
    w.massive.empty_days = {s1}
    assert w.run(publication_delay=w.cal.delay_until(s1)).exit_code == 0
    # night 2: s1 still empty while the later s2 is published: grace (1) exceeded
    w.massive.requests.clear()
    night2 = w.run()
    assert (night2.outcome, night2.exit_code) == ("degraded", 3)
    assert s1.isoformat() in {p.rsplit("/", 1)[1] for p in w.massive.grouped()}  # re-asked
    report = _report(w)
    assert "session_not_published" in report["reasons"]
    assert w.ntfy.sent[-1]["priority"] == "high"


def test_gap_filled_by_tiingo(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    result = w.run()
    assert (result.outcome, result.exit_code) == ("ok", 0)
    assert w.tiingo.requests == ["DDD"]
    ids = w.read("instrument_identifiers")
    rows = ids.filter(pc.equal(ids["source_code"], "tiingo")).to_pylist()
    assert [(r["id_value"], r["valid_date"], r["link_reason"]) for r in rows] == [
        ("tiingo:DDD", w.cal.due[-1], None)
    ]
    assert rows[0]["instrument_id"] == w.instrument_of("DDD")
    report = _report(w)
    assert report["calls"]["tiingo"] == 1 and report["fallback"]["requested"] == 1
    assert report["gaps"] == []
    _no_duplicate_prices(w)


def test_gap_unexplained_degrades(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    w.tiingo.unknown = {"DDD"}
    result = w.run()
    assert (result.outcome, result.exit_code) == ("degraded", 3)
    sent = w.ntfy.sent[-1]
    assert sent["priority"] == "high" and "DDD" in sent["body"]
    report = _report(w)
    assert [(g["ticker"], g["session"]) for g in report["gaps"]] == [
        ("DDD", w.cal.due[-1].isoformat())
    ]
    assert report["gaps"][0]["cls"] in ("missing", "unmapped")
    ids = w.read("instrument_identifiers")
    assert not ids.filter(pc.equal(ids["source_code"], "tiingo")).num_rows  # nothing to map


def test_allow_degraded_is_the_cli_s_choice(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    w.tiingo.unknown = {"DDD"}
    assert w.run().exit_code == 3  # the run says degraded; --allow-degraded maps it in the CLI


def test_exception_explains(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    day = w.cal.due[-1]
    path = w.paths["reports"].parent / "exceptions.csv"
    with path.open("w", newline="") as fh:
        out = csv.writer(fh)
        out.writerow(
            ["instrument_id", "session_from", "session_to", "reason", "evidence",
             "verified_by", "verified_at", "recheck_by"]
        )  # fmt: skip
        out.writerow(
            [w.instrument_of("DDD"), day.isoformat(), day.isoformat(), "halted",
             "synthetic", "marc", day.isoformat(), (day + timedelta(days=60)).isoformat()]
        )  # fmt: skip
    w.massive.absent = {"DDD": day}
    result = w.run(exceptions_path=path)
    assert (result.outcome, result.exit_code) == ("ok", 0)
    report = _report(w)
    assert [(g["ticker"], g["cls"]) for g in report["gaps"]] == [("DDD", "explained_exception")]
    assert w.tiingo.requests == []  # an explained gap is never asked for


def test_interrupted_run_recovers(daily_world, monkeypatch):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    real = run_module.publish_market
    calls = []

    def flaky(cfg, **kw):
        calls.append(1)
        if len(calls) == 2:  # the publish after the Massive build: the container dies
            raise PublishError("publisher lock still busy after 0 retries")
        return real(cfg, **kw)

    monkeypatch.setattr(run_module, "publish_market", flaky)
    first = w.run()
    assert (first.outcome, first.exit_code) == ("error", 1)
    assert _report(w)["error"] == "PublishError"
    assert w.ntfy.sent[-1]["priority"] == "urgent"
    assert w.landed()  # the built batches stayed in landing/
    monkeypatch.setattr(run_module, "publish_market", real)
    second = w.run()
    assert second.exit_code == 0
    assert not w.landed()
    prices = w.read("prices")
    assert prices.filter(pc.equal(prices["valid_date"], w.cal.due[-1])).num_rows == 4
    _no_duplicate_prices(w)


def test_second_run_same_night_writes_nothing(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    assert w.run().exit_code == 0
    rows, dumps = w.rows(), w.dumps()
    w.massive.requests.clear()
    again = w.run()
    assert (again.outcome, again.exit_code) == ("ok", 0)
    assert w.rows() == rows
    assert w.dumps() == dumps  # nothing to publish: no dump
    assert w.massive.grouped() == []
    assert not w.landed()


def test_small_batches_land_split(daily_world, monkeypatch):
    w = daily_world
    w.catch_up(w.cal.due[-3])
    seen = []
    real = run_module.publish_market

    def spy(cfg, **kw):
        seen.append(len(list(cfg.landing.glob("prices_v1/*"))))
        return real(cfg, **kw)

    monkeypatch.setattr(run_module, "publish_market", spy)
    assert w.run(max_batch_rows=3).exit_code == 0
    assert max(seen) >= 3  # 8 new price rows in batches of at most 3
    report = _report(w)
    assert report["publish"]["batches"] >= 3


def test_precondition_no_massive_mapping(daily_world):
    w = daily_world  # history only: no Massive catch-up
    result = w.run()
    assert (result.outcome, result.exit_code) == ("error", 1)
    assert "massive" in result.line and "catch-up" in result.line
    assert not w.landed() and not w.dumps()
    assert not w.paths["archive"].exists() or not any(w.paths["archive"].rglob("*.bin"))
    assert w.massive.requests == [] and w.tiingo.requests == []
    assert _report(w)["error"] == "PreconditionError"
    assert w.ntfy.sent[-1]["priority"] == "urgent"


def test_dry_run_spends_no_quota(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-3])
    w.massive.absent = {"DDD": w.cal.due[-3]}
    landed, rows = w.landed(), w.rows()
    archived = sorted(w.paths["archive"].rglob("*"))
    result = w.run(write=False)
    assert result.exit_code in (0, 3)
    assert "dry run" in result.line and "sessions=2" in result.line
    assert w.massive.requests == [] and w.tiingo.requests == [] and w.ntfy.sent == []
    assert w.landed() == landed and w.rows() == rows
    assert sorted(w.paths["archive"].rglob("*")) == archived
    assert w.reports() == [] and not w.dumps()


def test_ntfy_failures_are_reported(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.ntfy.status = 503
    assert w.run().exit_code == 0
    assert _report(w)["ntfy"] == "failed:http_503"

    def refuse(request):
        raise httpx.ConnectError("synthetic")

    deps = w.deps(http=httpx.Client(transport=httpx.MockTransport(refuse)))
    assert w.run(deps=deps).exit_code == 0
    assert _report(w)["ntfy"] == "failed:ConnectError"


def test_report_accepts_send_ntfy_outputs(tmp_path, daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    assert w.run().exit_code == 0
    data = dict(_report(w))
    for status in ("failed:ConnectError", "failed:http_503", "off", "sent"):
        write_daily_report(tmp_path, "r1", {**data, "ntfy": status})


def test_exception_in_a_step_is_an_error_report(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])

    def broken():
        raise OSError("synthetic /private/path detail")

    deps = w.deps(massive=broken)
    result = run_daily(w.config(), deps, write=True)
    assert (result.outcome, result.exit_code) == ("error", 1)
    report = _report(w)
    assert report["error"] == "OSError"
    assert "/private/path" not in str(report)
    assert w.ntfy.sent[-1] == {
        "title": "market-data: error",
        "priority": "urgent",
        "body": "error: OSError",
    }


def test_now_must_be_aware(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    result = w.run(deps=w.deps(now=lambda: datetime.now(UTC).replace(tzinfo=None)))
    assert result.exit_code == 1


def _manual_mapping(world, monkeypatch, rows) -> None:
    path = world.paths["reports"].parent / "manual.csv"
    with path.open("w", newline="") as fh:
        out = csv.writer(fh)
        out.writerow(
            ["source_code", "source_symbol", "instrument_id", "composite_figi", "valid_date",
             "valid_to", "link_reason"]
        )  # fmt: skip
        out.writerows(rows)
    monkeypatch.setenv("MOF_MARKET_MANUAL_MAPPING", str(path))


def _manual_rows(world) -> list[dict]:
    ids = world.read("instrument_identifiers")
    rows = ids.filter(pc.equal(ids["source_code"], "manual")).to_pylist()
    return sorted(rows, key=lambda r: (r["id_value"], str(r["valid_date"]), str(r["known_at"])))


def test_published_manual_rows_survive_a_map_without_the_manual_file(daily_world, monkeypatch):
    w = daily_world
    first, start = w.cal.history[0].isoformat(), w.cal.history[-4].isoformat()
    # reviewed rows published by the catch-up: a closed rename on the daily source and a closed
    # fallback window, both under source manual
    _manual_mapping(
        w,
        monkeypatch,
        [
            ["massive", "AAAOLD", w.instrument_of("AAA"), "", first, start, "manual"],
            ["tiingo", "BBB", w.instrument_of("BBB"), "", first, start, "manual"],
        ],
    )
    w.catch_up(w.cal.due[-2])
    before = _manual_rows(w)
    assert [r["id_value"] for r in before] == ["massive:AAAOLD", "tiingo:BBB"]
    monkeypatch.delenv("MOF_MARKET_MANUAL_MAPPING")  # the nightly job runs without the file
    result = w.run()
    assert result.exit_code == 0
    assert any(line.startswith("map: ") for line in _report(w)["steps"])  # the map did run
    assert _manual_rows(w) == before  # no closing or restating row of source manual landed


def test_fallback_conflict_with_a_manual_row(daily_world, monkeypatch):
    w = daily_world
    # a reviewed fallback window landed as source manual: tiingo:DDD names AAA's instrument
    row = ["tiingo", "DDD", w.instrument_of("AAA"), "", w.cal.history[0].isoformat()]
    _manual_mapping(w, monkeypatch, [[*row, "", "manual"]])
    w.catch_up(w.cal.due[-2])
    assert [r["id_value"] for r in _manual_rows(w)] == ["tiingo:DDD"]
    w.massive.absent = {"DDD": w.cal.due[-1]}
    result = w.run()
    assert result.exit_code == 3
    assert w.tiingo.requests == []  # never asked, never landed on a second instrument
    report = _report(w)
    assert report["fallback"]["skipped_conflict"] == 1 and report["fallback"]["requested"] == 0
    ids = w.read("instrument_identifiers")
    assert not ids.filter(pc.equal(ids["source_code"], "tiingo")).num_rows


# --- fix round 1: dead feed, step errors, windowed reads, run-level paths -------------------------


def test_dead_feed_degrades(daily_world):
    w = daily_world
    s1, s2 = w.cal.due[-2], w.cal.due[-1]
    w.catch_up(w.cal.due[-3])
    w.massive.empty_days = {s1, s2}  # 200 + empty for every session
    result = w.run()
    assert (result.outcome, result.exit_code) == ("degraded", 3)
    report = _report(w)
    assert "session_not_published" in report["reasons"]
    assert report["counts"]["session_not_published"] == 8
    assert w.ntfy.sent[-1]["priority"] == "high"


def test_one_empty_session_without_a_later_due_one_is_within_grace(daily_world):
    w = daily_world
    s1 = w.cal.due[-1]
    w.catch_up(w.cal.due[-2])
    w.massive.empty_days = {s1}
    assert w.run().exit_code == 0
    assert _report(w)["counts"]["session_not_published"] == 4


def test_step_error_fails_the_run(daily_world, monkeypatch):
    from market_data import pipeline

    w = daily_world
    w.catch_up(w.cal.due[-2])
    real = pipeline.build

    def broken(adapter, **kw):
        real(adapter, **{**kw, "write": False})
        summary = pipeline.summarize_safely("r", started_at=kw["started_at"], error=KeyError("x"))
        return pipeline.StepResult("build", summary, True, adapter.source_code)

    monkeypatch.setattr(pipeline, "build", broken)
    result = w.run()
    assert (result.outcome, result.exit_code) == ("error", 1)
    report = _report(w)
    assert report["error"] == "StepError"
    assert any(line.startswith("build: error") for line in report["steps"])
    assert w.ntfy.sent[-1]["priority"] == "urgent"


def test_reads_are_windowed_and_once_per_phase(daily_world, monkeypatch):
    from market_data.daily import _steps

    w = daily_world
    w.catch_up(w.cal.due[-2])
    seen = []
    real = _steps.read_store

    def spy(cfg, as_of, window, indices):
        view = real(cfg, as_of, window, indices)
        seen.append((window, view))
        return view

    monkeypatch.setattr(_steps, "read_store", spy)
    assert w.run().exit_code == 0
    # setup, then once after each publish that changed the store (map, build): never more
    assert len(seen) == 3
    window, view = seen[0]
    assert window[0] > w.cal.history[0]  # the history's oldest prices are never read
    days = view.inputs.prices["valid_date"].to_pylist()
    assert min(days) >= window[0] and max(days) <= window[1]
    assert view.inputs.prices.num_rows < w.read("prices").num_rows


def _symbol_requests(world) -> list[str]:
    return [p for p in world.massive.requests if p.endswith("/reference/tickers")]


def test_symbols_fresh_are_not_fetched_again(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    assert w.run().exit_code == 0
    assert _symbol_requests(w) == []


def test_symbols_due_when_one_list_is_missing(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    # the inactive list was never archived: the older of the two lists is "never"
    for sidecar in w.paths["archive"].rglob("symbols/*.json"):
        payload = sidecar.with_suffix(".bin")
        if b'"active": "false"' in payload.read_bytes():
            payload.unlink()
            sidecar.unlink()
    assert w.run().exit_code == 0
    assert len(_symbol_requests(w)) == 2  # both lists fetched again


def test_composition_stale_guard(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    result = w.run(max_snapshot_age_days=1)
    assert (result.outcome, result.exit_code) == ("degraded", 3)
    assert "composition_stale" in _report(w)["reasons"]


def test_no_members_guard(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    result = w.run(verdict_indices=("IDX1", "IDX2"))  # IDX2: no member at all
    assert result.exit_code == 3
    assert "no_members" in _report(w)["reasons"]


def test_catchup_too_large_is_an_error(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-3])
    result = w.run(max_catchup_sessions=1)  # two sessions to do
    assert (result.outcome, result.exit_code) == ("error", 1)
    assert _report(w)["error"] == "CatchupTooLargeError"
    assert "manual catch-up" in result.line
    assert w.massive.grouped() == [] and not w.landed()


def test_dump_failure_blocks_publish(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    rows = w.rows()
    blocker = w.paths["store"] / "not-a-dir"
    blocker.write_text("x")
    result = w.run(deps=w.deps(backups=blocker))
    assert (result.outcome, result.exit_code) == ("error", 1)
    assert _report(w)["error"] == "DumpError"
    assert w.rows() == rows  # nothing published
    assert w.landed()  # the landed batches wait for the next run


def _quota_file(world, body: str):
    state = world.paths["store"].parent / "state"
    state.mkdir()
    (state / "tiingo-quota.json").write_text(body)
    return state


def test_fallback_budget_spent_is_noted(daily_world):
    import json as _json

    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    month = datetime.now(UTC).strftime("%Y-%m")
    body = {"version": 1, "requests": [], "month": month, "symbols": [f"S{i}" for i in range(500)]}
    state = _quota_file(w, _json.dumps(body))
    result = w.run(deps=w.deps(state_dir=state))
    assert result.exit_code == 3  # the gap stays unexplained
    report = _report(w)
    assert "tiingo_budget" in report["notes"]
    assert "tiingo_state_unreadable" not in report["notes"]
    assert report["fallback"]["skipped_budget"] == 1 and w.tiingo.requests == []


def test_fallback_state_unreadable_is_noted(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    state = _quota_file(w, "not json")
    assert w.run(deps=w.deps(state_dir=state)).exit_code == 3
    notes = _report(w)["notes"]
    assert {"tiingo_state_unreadable", "tiingo_budget"} <= set(notes)
    assert "tiingo_quota_persistence_off" not in notes
    assert w.tiingo.requests == []


def test_invalid_report_data_is_an_error_before_ntfy(daily_world, monkeypatch):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    real = run_module.validate_daily_report
    calls = []

    def first_fails(data):
        calls.append(1)
        if len(calls) == 1:
            raise ValueError("report: invalid value for key 'gaps'")
        real(data)

    monkeypatch.setattr(run_module, "validate_daily_report", first_fails)
    result = w.run()
    assert (result.outcome, result.exit_code) == ("error", 1)
    assert [m["priority"] for m in w.ntfy.sent] == ["urgent"]  # never the invalid content
    report = _report(w)
    assert report["error"] == "ValueError" and report["gaps"] == []


def test_failing_clock_is_an_error_report(daily_world):
    w = daily_world

    def broken():
        raise RuntimeError("clock")

    result = w.run(deps=w.deps(now=broken))
    assert (result.outcome, result.exit_code) == ("error", 1)
    assert _report(w)["error"] == "RuntimeError"


# --- fix round 2: OpenFIGI through the run, manual mapping through the deps -----------------------


def test_openfigi_member_share_and_one_rotated_pool(daily_world, fake_figi):
    import math

    w = daily_world
    mapped = [f"X{i:02d}" for i in range(1, 7)]
    w.massive.extra = list(mapped)  # priced, in no tickers list: only OpenFIGI maps them
    w.massive.no_figi = {"CCC", "DDD"}  # members listed without their composite FIGI
    refused = {"CCC", "DDD"}  # refused every night: the groups stay stable
    w.catch_up(w.cal.due[-8], figi=fake_figi(refuse=refused))
    ids = w.read("instrument_identifiers")
    assert {v for v in ids["id_value"].to_pylist() if v.startswith("massive:X")} == {
        f"massive:{t}" for t in mapped
    }
    nights = w.cal.due[-7:-1]
    w.massive.absent = {"X06": nights[0]}  # a mapped series whose span ends: never asked
    unmapped = ["Y07", "Y08", "Y09", "Y10"]  # new non-member tickers, unmapped
    w.massive.extra = [*mapped, *unmapped]
    pool = [*mapped[:5], *unmapped]  # 9 jobs; cap 3: 1 member slot, 2 pool slots
    needed = math.ceil(len(pool) / 2) + 1
    assert len(nights) >= needed
    members_asked, pool_asked = [], []
    for night in nights[:needed]:
        client = fake_figi(refuse=refused)
        deps = w.deps(openfigi=lambda c=client: c)
        result = w.run(deps=deps, openfigi_max_jobs=3, publication_delay=w.cal.delay_until(night))
        assert result.outcome != "error", result.line
        sent = [t for call in client.sent for t in call]
        assert len(sent) == 3 and _report(w)["calls"]["openfigi_jobs"] == 3
        assert sent[0] in refused and set(sent[1:]) <= set(pool)  # one member slot only
        members_asked.append(sent[0])
        pool_asked += sent[1:]
        assert "X06" not in sent
    assert set(pool_asked) == set(pool)  # every pool job asked at least once
    assert set(members_asked) == refused  # a refused member does not hold the slot for good


def test_manual_mapping_through_the_deps(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    path = w.paths["reports"].parent / "manual.csv"
    with path.open("w", newline="") as fh:
        out = csv.writer(fh)
        out.writerow(
            ["source_code", "source_symbol", "instrument_id", "composite_figi", "valid_date",
             "valid_to", "link_reason"]
        )  # fmt: skip
        out.writerow(
            ["massive", "AAAOLD", w.instrument_of("AAA"), "", w.cal.history[0].isoformat(),
             w.cal.history[-4].isoformat(), "manual"]
        )  # fmt: skip
    assert _manual_rows(w) == []
    assert w.run(deps=w.deps(manual_mapping=path)).exit_code == 0
    assert [r["id_value"] for r in _manual_rows(w)] == ["massive:AAAOLD"]


def test_symbols_due_when_one_list_is_old(daily_world):
    import json as _json

    w = daily_world
    w.catch_up(w.cal.due[-2])
    old = (datetime.now(UTC) - timedelta(days=14)).isoformat()
    for sidecar in w.paths["archive"].rglob("symbols/*.json"):
        if b'"active": "false"' in sidecar.with_suffix(".bin").read_bytes():
            meta = _json.loads(sidecar.read_text())
            sidecar.write_text(_json.dumps({**meta, "fetched_at": old}))
    assert w.run().exit_code == 0  # the active list is fresh, the inactive one two weeks old
    assert len(_symbol_requests(w)) == 2


def test_dry_run_failing_close_is_an_error(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])

    def make():
        adapter = w.massive.make()

        def boom():
            raise OSError("close failed")

        adapter.close = boom
        return adapter

    result = w.run(write=False, deps=w.deps(massive=make))
    assert (result.outcome, result.exit_code) == ("error", 1)
    assert "OSError" in result.line and w.reports() == []


def test_bare_error_report_keeps_counts(daily_world, monkeypatch):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    real = run_module.validate_daily_report
    calls = []

    def first_fails(data):
        calls.append(1)
        if len(calls) == 1:
            raise ValueError("report: invalid value for key 'gaps'")
        real(data)

    monkeypatch.setattr(run_module, "validate_daily_report", first_fails)
    assert w.run().exit_code == 1
    report = _report(w)
    assert report["sessions_done"] == [w.cal.due[-1].isoformat()]
    assert report["publish"]["batches"] > 0 and report["steps"]
    assert report["gaps"] == [] and report["counts"] == {}


# --- final fix wave -------------------------------------------------------------------------------


def _land(world, contract, rows) -> None:
    """Land ``rows`` (contract schema) as a new vintage and publish them."""
    import pyarrow as pa
    from open_data_store.publisher import publish_pending
    from open_data_store.reader import Store
    from open_data_store.sources import published_sources

    from market_data import pipeline

    with Store.open(world.cfg) as store:
        pub = published_sources(store)
    pipeline.land(
        [(contract, pa.Table.from_pylist(rows, schema=contract.schema))],
        landing=world.cfg.landing,
        run_id="synthetic-fix",
        published=pub,
    )
    done = publish_pending(world.cfg)
    assert done.exit_code == 0 and not done.quarantined


def _latest(world, contract) -> list[dict]:
    table = world.read(contract.table_name)
    return table.select(contract.schema.names).cast(contract.schema).to_pylist()


def _snapshot(world, index: str, day, drop: tuple[str, ...] = ()) -> None:
    """A new snapshot of ``index`` dated ``day``: the members of IDX1's newest snapshot, less the
    instruments of the tickers in ``drop``."""
    from open_data_store.contracts.standard.market import INDEX_SNAPSHOTS

    _open_export_mapping(world)
    rows = [r for r in _latest(world, INDEX_SNAPSHOTS) if r["index_code"] == "IDX1"]
    newest = max(r["valid_date"] for r in rows)
    rows = [r for r in rows if r["valid_date"] == newest]
    gone = {_export_symbol(world, t) for t in drop}
    kept = [r for r in rows if r["source_symbol"] not in gone]
    now = datetime.now(UTC)
    _land(
        world,
        INDEX_SNAPSHOTS,
        [
            {
                **r,
                "index_code": index,
                "valid_date": day,
                "known_at": now,
                "snapshot_size": len(kept),
            }
            for r in kept
        ],  # fmt: skip
    )


def _open_export_mapping(world) -> None:
    """The export's member mapping kept open (as a later composition refresh's map does), so a
    snapshot dated after the export resolves its members."""
    from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS

    rows = [
        r
        for r in _latest(world, INSTRUMENT_IDENTIFIERS)
        if r["id_scheme"] == "source_symbol" and r["id_value"].startswith("my_export:")
    ]
    now = datetime.now(UTC)
    _land(world, INSTRUMENT_IDENTIFIERS, [{**r, "valid_to": None, "known_at": now} for r in rows])


def _export_symbol(world, ticker: str) -> str:
    from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS

    iid = world.instrument_of(ticker)
    found = {
        r["id_value"].partition(":")[2]
        for r in _latest(world, INSTRUMENT_IDENTIFIERS)
        if r["instrument_id"] == iid
        and r["id_scheme"] == "source_symbol"
        and r["id_value"].startswith("my_export:")
    }
    assert len(found) == 1
    return found.pop()


def test_unresolved_member_degrades(daily_world):
    """A member whose export mapping is closed leaves ``membership_intervals``: it must not
    leave the verdict silently (it would read ``ok`` with no cell for it)."""
    from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS

    w = daily_world
    w.catch_up(w.cal.due[-2])
    iid = w.instrument_of("DDD")
    rows = [
        r
        for r in _latest(w, INSTRUMENT_IDENTIFIERS)
        if r["instrument_id"] == iid
        and r["id_scheme"] == "source_symbol"
        and r["id_value"].startswith("my_export:")
    ]
    assert rows
    now = datetime.now(UTC)
    _land(
        w,
        INSTRUMENT_IDENTIFIERS,
        [{**r, "valid_to": r["valid_date"], "known_at": now} for r in rows],
    )
    w.massive.absent = {"DDD": w.cal.due[-1]}
    w.tiingo.unknown = {"DDD"}
    result = w.run()
    assert (result.outcome, result.exit_code) == ("degraded", 3)
    report = _report(w)
    assert "members_unresolved" in report["reasons"]
    assert report["members_unresolved"] > 0
    assert "members_unresolved" in w.ntfy.sent[-1]["body"]


def test_no_unresolved_member_counts_zero(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    assert w.run().exit_code == 0
    assert _report(w)["members_unresolved"] == 0


def test_late_mapping_rebuilds_archived_sessions(daily_world):
    """A symbol that gains its daily-source mapping on night 2 has its archived sessions of the
    checked window built (not only the sessions fetched that night); re-landed identical rows
    are skipped by the publisher."""
    w = daily_world
    s1, s2 = w.cal.due[-2], w.cal.due[-1]
    w.massive.no_figi = {"DDD"}
    w.catch_up(w.cal.due[-3])
    night1 = w.run(publication_delay=w.cal.delay_until(s1), tiingo_max_symbols_per_run=0)
    assert night1.outcome == "degraded"
    assert {g["ticker"] for g in _report(w)["gaps"]} == {"DDD"}
    w.massive.no_figi = set()
    night2 = w.run(tiingo_max_symbols_per_run=0, deps=_aged_symbols(w))
    report = _report(w)
    assert (night2.outcome, night2.exit_code) == ("ok", 0), report["gaps"]
    assert report["gaps"] == []
    prices = w.read("prices")
    ddd = prices.filter(
        pc.and_(
            pc.equal(prices["source_code"], "massive"), pc.equal(prices["source_symbol"], "DDD")
        )
    )
    built = set(ddd["valid_date"].to_pylist())
    assert {s1, s2} <= built
    assert w.cal.due[-4] in built  # an archived session of the catch-up, before tonight's fetch
    assert report["publish"]["skipped_rows"] > 0  # the other symbols' rows re-landed, skipped
    _no_duplicate_prices(w)


def _aged_symbols(world):
    """The archived symbols lists made two weeks old; the world's deps. A refresh is due after
    seven days even for a night judged at the last session, up to five days ago after a closure."""
    import json as _json

    old = (datetime.now(UTC) - timedelta(days=14)).isoformat()
    for sidecar in world.paths["archive"].rglob("symbols/*.json"):
        meta = _json.loads(sidecar.read_text())
        sidecar.write_text(_json.dumps({**meta, "fetched_at": old}))
    return world.deps()


def test_new_index_first_snapshot_inside_the_retry_window(daily_world):
    """Sessions before an index's first snapshot are not member sessions: no ``no_members``."""
    w = daily_world
    w.catch_up(w.cal.due[-2])
    _snapshot(w, "IDX2", w.cal.due[-5])
    result = w.run(verdict_indices=("IDX1", "IDX2"))
    report = _report(w)
    assert "no_members" not in report["reasons"]
    assert (result.outcome, result.exit_code) == ("ok", 0), report["reasons"]


def test_former_member_jump_does_not_degrade(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    _snapshot(w, "IDX1", w.cal.due[-3], drop=("DDD",))
    w.massive.scale = {"DDD": (w.cal.due[-1], 1.8)}
    result = w.run()
    report = _report(w)
    assert (result.outcome, result.exit_code) == ("ok", 0), report["reasons"]
    assert report["issues"] == []


def test_member_jump_is_reported_as_an_issue(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.scale = {"AAA": (w.cal.due[-1], 1.8)}
    result = w.run()
    assert (result.outcome, result.exit_code) == ("degraded", 3)
    report = _report(w)
    assert report["reasons"] == ["jump_without_action"]
    assert report["issues"] == [
        {
            "instrument_id": w.instrument_of("AAA"),
            "session": w.cal.due[-1].isoformat(),
            "issue": "jump_without_action",
            "ticker": "AAA",
        }
    ]
    md = next(p for p in result.report_paths if p.suffix == ".md").read_text()
    assert "## Issues" in md and "jump_without_action" in md
    assert "reasons: jump_without_action" in w.ntfy.sent[-1]["body"]


def test_counts_by_session(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    assert w.run().exit_code == 0
    report = _report(w)
    by_session = report["counts_by_session"]
    assert by_session[w.cal.due[-1].isoformat()]["ok"] == 4
    for cls, n in report["counts"].items():
        assert sum(c[cls] for c in by_session.values()) == n


def test_run_time_and_memory_reported(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    assert w.run().exit_code == 0
    run = _report(w)["run"]
    assert set(run) == {"seconds", "peak_rss_mib"}
    assert run["seconds"] >= 0 and run["peak_rss_mib"] > 0


def test_fallback_refresh_reads_only_the_absence_proofs(daily_world, monkeypatch):
    from market_data.daily import _steps

    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    w.tiingo.unknown = {"DDD"}
    calls = Counter()
    for name in ("massive_delistings", "massive_active_tickers", "tiingo_absent"):
        real = getattr(_steps, name)

        def spy(*a, _real=real, _name=name, **kw):
            calls[_name] += 1
            return _real(*a, **kw)

        monkeypatch.setattr(_steps, name, spy)
    assert w.run().exit_code == 3
    assert w.tiingo.requests == ["DDD"]
    assert calls == {"massive_delistings": 1, "massive_active_tickers": 1, "tiingo_absent": 2}


# --- provider failures (D8): degraded, never error; keys refused stay errors ------------------


def test_fallback_failure_degrades_with_daily_data_published(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    w.tiingo.fail = {"DDD": 400}
    result = w.run()
    assert (result.outcome, result.exit_code) == ("degraded", 3), result.line
    report = _report(w)
    assert "provider_error" in report["reasons"] and report["error"] is None
    assert "provider_error_tiingo_prices" in report["notes"]
    prices = w.read("prices")
    newest = prices.filter(pc.equal(prices["valid_date"], w.cal.due[-1]))
    assert newest.num_rows == 3  # the daily source's rows published (DDD absent there)
    assert w.ntfy.sent[-1]["priority"] == "high"


def test_symbols_refresh_failure_degrades_prices_still_built(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.fail = {"/reference/tickers": 400}
    result = w.run(deps=_aged_symbols(w))
    assert (result.outcome, result.exit_code) == ("degraded", 3), result.line
    report = _report(w)
    assert report["reasons"] == ["provider_error"]
    assert "provider_error_massive_symbols" in report["notes"]
    assert any(p.endswith("/reference/tickers") for p in w.massive.requests)
    prices = w.read("prices")
    assert prices.filter(pc.equal(prices["valid_date"], w.cal.due[-1])).num_rows == 4


def test_daily_prices_failure_degrades(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-3])
    w.massive.fail = {w.cal.due[-2].isoformat(): 400}  # one grouped session refused
    result = w.run()
    assert (result.outcome, result.exit_code) == ("degraded", 3), result.line
    report = _report(w)
    assert "provider_error" in report["reasons"]
    assert "provider_error_massive_prices" in report["notes"]
    assert report["sessions_done"] == [w.cal.due[-1].isoformat()]


def test_session_not_published_yet_degrades_and_is_asked_again(daily_world):
    # Massive refuses the newest session as "today's data before end of day" while it is still
    # its current trade date (17:00 ET after the close): degraded, not a key error
    w = daily_world
    w.catch_up(w.cal.due[-2])
    newest = w.cal.due[-1]
    w.massive.today_refused = {newest}
    w.massive.now = w.cal.close_utc[newest] + timedelta(hours=1)
    result = w.run()
    assert (result.outcome, result.exit_code) == ("degraded", 3), result.line
    report = _report(w)
    assert report["error"] is None
    assert "session_not_published" in report["reasons"]
    assert "provider_error" not in report["reasons"]
    assert f"massive_not_published_{newest.isoformat().replace('-', '_')}" in report["notes"]
    assert newest.isoformat() not in report["sessions_done"]
    assert w.ntfy.sent[-1]["priority"] == "high"
    prices = w.read("prices")
    assert prices.filter(pc.equal(prices["valid_date"], newest)).num_rows == 0
    # the next night: published, asked again, ok
    w.massive.today_refused, w.massive.now = set(), None
    asked = len(w.massive.grouped())
    result = w.run()
    assert (result.outcome, result.exit_code) == ("ok", 0), result.line
    assert w.massive.grouped()[asked:][-1].endswith(newest.isoformat())


def _new_york(day: date, hour: int, minute: int = 0) -> datetime:
    return datetime.combine(day, time(hour, minute), ZoneInfo("America/New_York")).astimezone(UTC)


# Massive's trade date turns at 21:00 ET whatever the close: 2026-12-23 closes at 16:00 ET,
# 2026-12-24 at 13:00 ET (early close). The world's calendar and the night's clock are pinned to
# that evening, so the real date never decides the outcome.
_TURNED = [_new_york(date(2026, 12, 23), 22), _new_york(date(2026, 12, 24), 22)]
_NOT_TURNED = [_new_york(date(2026, 12, 23), 20, 59), _new_york(date(2026, 12, 24), 20, 59)]


def _night_refused_today(w, now: datetime):
    """The night at ``now`` whose newest due session Massive refuses as "today's data"."""
    newest = w.cal.due[-1]
    assert newest == now.astimezone(ZoneInfo("America/New_York")).date()
    # the catch-up on a pinned clock too (Massive's plan window is measured from it), earlier
    # than the night's: one archive stamp per fetch
    w.massive.now = _new_york(newest, 9)
    w.catch_up(w.cal.due[-2])
    w.massive.today_refused = {newest}
    w.massive.now = now
    # the world's own delay (two hours), so the session is due on both sides of the turn
    return w.run(publication_delay=PUBLICATION_DELAY, deps=w.deps(now=lambda: now))


@pytest.mark.parametrize("daily_world", _TURNED, indirect=True, ids=["normal", "early_close"])
def test_today_refused_after_the_trade_date_turned_stays_an_error(daily_world):
    w = daily_world
    result = _night_refused_today(w, w.cal.now)
    assert (result.outcome, result.exit_code) == ("error", 1)
    assert _report(w)["error"] == "MassiveKeyError"
    assert w.ntfy.sent[-1]["priority"] == "urgent"


@pytest.mark.parametrize("daily_world", _NOT_TURNED, indirect=True, ids=["normal", "early_close"])
def test_today_refused_before_the_trade_date_turned_is_not_published(daily_world):
    # one minute before the turn, even six hours after an early close: degraded, not an error
    w = daily_world
    result = _night_refused_today(w, w.cal.now)
    assert (result.outcome, result.exit_code) == ("degraded", 3), result.line
    assert _report(w)["error"] is None
    assert "session_not_published" in _report(w)["reasons"]


# 2026-12-23 closes at 16:00 ET: with the product's own delay (six hours) it is due at 22:00 ET
_DELAY_OVER = [_new_york(date(2026, 12, 23), 22), _new_york(date(2026, 12, 23), 21, 59)]


@pytest.mark.parametrize("daily_world", _DELAY_OVER, indirect=True, ids=["due", "a_minute_early"])
def test_the_product_s_own_delay_decides_the_night(daily_world):
    """A whole night under the default delay, not the world's: the session is fetched and priced
    from the minute it is due, and not asked before."""
    w, newest = daily_world, date(2026, 12, 23)
    assert w.cal.due[-1] == newest
    w.massive.now = _new_york(newest, 9)
    w.catch_up(w.cal.due[-2])
    w.massive.now = now = w.cal.now
    default = DailyConfig.from_env({}).publication_delay
    result = w.run(publication_delay=default, deps=w.deps(now=lambda: now))
    due = now == _DELAY_OVER[0]
    assert (result.outcome, result.exit_code) == ("ok", 0), result.line
    assert _report(w)["sessions_done"] == ([newest.isoformat()] if due else [])
    assert len(w.massive.grouped()) == (1 if due else 0)
    prices = w.read("prices")
    assert prices.filter(pc.equal(prices["valid_date"], newest)).num_rows == (4 if due else 0)


def test_daily_key_refused_stays_an_error(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.fail = {"/aggs/grouped/": 401}
    result = w.run()
    assert (result.outcome, result.exit_code) == ("error", 1)
    assert _report(w)["error"] == "MassiveKeyError"
    assert w.ntfy.sent[-1]["priority"] == "urgent"


def test_openfigi_failure_degrades(daily_world, fake_figi):
    from market_data.resolve.openfigi import OpenFigiError

    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.extra = ["Y07"]  # a new unmapped ticker: one OpenFIGI job offered

    class Broken(fake_figi):
        def map(self, jobs):
            raise OpenFigiError("OpenFIGI still answers HTTP 429 after 3 retries")

    result = w.run(deps=w.deps(openfigi=Broken))
    assert (result.outcome, result.exit_code) == ("degraded", 3), result.line
    report = _report(w)
    assert report["reasons"] == ["provider_error"]
    assert "provider_error_openfigi_map" in report["notes"]
    prices = w.read("prices")
    assert prices.filter(pc.equal(prices["valid_date"], w.cal.due[-1])).num_rows == 4


def test_report_write_failure_sends_a_second_urgent_alert(daily_world, monkeypatch):
    w = daily_world
    w.catch_up(w.cal.due[-2])

    def refuse(*a, **kw):
        raise OSError("synthetic /private/path")

    monkeypatch.setattr(run_module, "write_daily_report", refuse)
    result = w.run()
    assert result.exit_code == 1
    assert [m["priority"] for m in w.ntfy.sent] == ["min", "urgent"]
    assert w.ntfy.sent[-1]["body"].startswith("error: OSError")
    assert "/private" not in w.ntfy.sent[-1]["body"]


def test_openfigi_every_current_member_is_in_the_member_share(daily_world, fake_figi):
    """A mapped member ticker offered to OpenFIGI takes the member share, not the pool."""
    w = daily_world
    w.massive.no_figi = {"CCC"}  # listed without its FIGI: offered to OpenFIGI every night
    w.catch_up(w.cal.due[-2], figi=fake_figi())  # ... and mapped through it
    ids = w.read("instrument_identifiers")
    assert "massive:CCC" in ids["id_value"].to_pylist()
    w.massive.extra = ["Y07", "Y08", "Y09", "Y10", "Y11"]  # a pool of unmapped tickers
    client = fake_figi()
    assert w.run(deps=w.deps(openfigi=lambda: client), openfigi_max_jobs=2).outcome != "error"
    sent = [t for call in client.sent for t in call]
    assert sent[0] == "CCC" and len(sent) == 2
    report = _report(w)
    line = next(s for s in report["steps"] if s.startswith("map: "))
    assert "openfigi_jobs=2 " in line
    offered = int(line.split("openfigi_offered=")[1].split()[0])
    assert offered >= 6 and report["calls"]["openfigi_jobs"] == 2


# --- a ticker that changed hands ------------------------------------------------------------------

STRANGER = "BBG000SYNDZ1"  # another security's composite FIGI


def _listed(**changes: list[dict]) -> list[dict]:
    """The active list's rows with each ticker of ``changes`` replaced by the rows given."""
    rows = [{"ticker": t, "composite_figi": f} for t, f in FIGI.items() if t not in changes]
    return rows + [r for given in changes.values() for r in given]


@pytest.mark.parametrize(
    "holder",
    [
        [{"ticker": "AAA", "name": "Other Corp", "type": "CS", "composite_figi": STRANGER}],
        # as Massive lists a preferred share that took a renamed member's ticker (SATS, 2026)
        [{"ticker": "AAA", "name": "Other Inc. 15% Series A Preferred Stock", "type": "PFD"}],
        [],
    ],
    ids=["other_figi", "without_figi", "not_listed"],
)
def test_fallback_never_asks_a_renamed_member_s_old_ticker(daily_world, holder):
    """The member AAA is listed as AAN: whoever answers to AAA at the fallback source is not the
    member, whose session stays a gap."""
    w = daily_world
    last = w.cal.due[-1]
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"AAA": last}
    w.massive.extra = ["AAN"]
    w.massive.active = _listed(AAA=[{"ticker": "AAN", "composite_figi": FIGI["AAA"]}, *holder])
    result = w.run(deps=_aged_symbols(w), publication_delay=w.cal.delay_until(last))
    assert w.tiingo.requests == []
    report = _report(w)
    assert (result.outcome, report["reasons"]) == ("degraded", ["unmapped"])
    assert [(g["ticker"], g["session"]) for g in report["gaps"]] == [("AAA", last.isoformat())]
    assert report["fallback"]["requested"] == 0 and report["fallback"]["skipped_conflict"] == 1
    prices = w.read("prices")
    assert not prices.filter(pc.equal(prices["source_code"], "tiingo")).num_rows


def test_fallback_asks_a_member_listed_under_another_composite_figi(daily_world):
    """The stored composite FIGI and Massive's can differ for the same share (KVUE, 2026): the
    member is still asked, and its night is not degraded for that."""
    w = daily_world
    last = w.cal.due[-1]
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": last}
    w.massive.active = _listed(DDD=[{"ticker": "DDD", "composite_figi": STRANGER}])
    result = w.run(deps=_aged_symbols(w), publication_delay=w.cal.delay_until(last))
    assert w.tiingo.requests == ["DDD"]
    assert (result.outcome, _report(w)["gaps"]) == ("ok", [])


def test_fallback_asks_a_member_s_ticker_listed_without_a_figi(daily_world):
    """A list row without a composite FIGI proves nothing: the gap is filled as before."""
    w = daily_world
    last = w.cal.due[-1]
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": last}
    w.massive.no_figi = {"DDD"}
    result = w.run(deps=_aged_symbols(w), publication_delay=w.cal.delay_until(last))
    assert w.tiingo.requests == ["DDD"]
    assert (result.outcome, _report(w)["gaps"]) == ("ok", [])


@pytest.mark.parametrize(
    ("active", "lost"),
    [
        ({"XX.B": {"F1"}}, False),  # its own, in the list's spelling
        ({"XX.B": {"F1"}, "XXN": {"F1"}}, False),  # listed under both
        ({"XX.B": set()}, False),  # no composite FIGI in the list: nothing proved
        ({"YYY": {"F9"}}, False),  # in no active list: a delisted member is still asked
        (None, False),  # no active list
        ({"XXN": {"F1"}}, True),
        ({"XXN": {"F1"}, "XX.B": set()}, True),
        ({"XXN": {"F1"}, "XX.B": {"F9"}}, True),
        ({"XX.B": {"F9"}}, False),  # another FIGI for the ticker, the member's nowhere
    ],
)
def test_ticker_lost(active, lost):
    assert run_module._ticker_lost("XX-B", {"F1"}, active) is lost
    assert run_module._ticker_lost("XX-B", set(), active) is False  # no FIGI to compare


def _etf_catalog(world, monkeypatch) -> str:
    """The ETF ``ETF1`` and AAA published as the two members of the catalogue ``cat1``; ETF1's
    instrument."""
    from open_data_store.contracts.standard.market import CATALOG_MEMBERS, INSTRUMENT_PROFILES

    from market_data.daily import _steps

    ids = world.read("instrument_identifiers").to_pylist()
    (etf,) = {r["instrument_id"] for r in ids if r["id_value"] == "massive:ETF1"}
    stamp = dict(
        known_at=datetime.now(UTC),
        known_at_kind="collected",
        known_at_basis="load_time",
        source_code="mof_catalog",
        valid_date=world.cal.history[0],
    )
    both = [etf, world.instrument_of("AAA")]
    profile = dict(instrument_type="etf", status="active", inception_date=world.cal.history[0])
    _land(world, INSTRUMENT_PROFILES, [{**stamp, **profile, "instrument_id": i} for i in both])
    _land(world, CATALOG_MEMBERS, [{**stamp, "catalog_code": "cat1", "instrument_id": i}
                                   for i in both])  # fmt: skip
    monkeypatch.setattr(_steps, "catalog_sizes", lambda config: {"cat1": 2})
    return etf


@pytest.mark.parametrize("renamed", [True, False], ids=["renamed", "liquidated"])
def test_renamed_catalogue_etf_stays_in_the_verdict(daily_world, monkeypatch, renamed):
    """Massive moves ETF1 to its inactive list. Listed as ETF2 (same composite FIGI, a ticker the
    mapper refuses to give a second series of the instrument): its session is a gap. Listed
    nowhere: an exit, as before."""
    w = daily_world
    last = w.cal.due[-1]
    etf = {"ticker": "ETF1", "type": "ETF", "composite_figi": "BBG000SYNE01"}
    w.massive.extra = ["ETF1"]
    w.massive.active = [*_listed(), etf]
    w.catch_up(w.cal.due[-2])
    instrument = _etf_catalog(w, monkeypatch)
    w.massive.extra = ["ETF2"] if renamed else []
    w.massive.active = [*_listed(), *([{**etf, "ticker": "ETF2"}] if renamed else [])]
    w.massive.inactive = [{**etf, "delisted_utc": f"{w.cal.due[-2].isoformat()}T00:00:00Z"}]
    result = w.run(
        deps=_aged_symbols(w),
        publication_delay=w.cal.delay_until(last),
        verdict_universe=frozenset({"indices", "catalog"}),
        verdict_catalogs=("cat1",),
    )
    report = _report(w)
    gaps = [(g["instrument_id"], g["session"], g["cls"]) for g in report["gaps"]]
    if renamed:
        assert (result.outcome, report["reasons"]) == ("degraded", ["unmapped"])
        assert gaps == [(instrument, last.isoformat(), "unmapped")]
    else:
        assert (result.outcome, gaps) == ("ok", [])


def _publish_report(**kw):
    """A publisher report's counted fields (the record reads attributes only)."""
    base = dict(
        published=[{"rows": 3}],
        skipped_duplicates=[],
        skipped_rows=2,
        quarantined=[],
        errors=[],
        left_pending={},
    )
    return SimpleNamespace(**{**base, **kw})


def test_dropped_enrichments_are_counted_in_the_publish_record():
    # open-data-store 0.6.0: a re-emitted row whose volume_exact the store could not add over a
    # published NULL; report only, the run's outcome is not changed by it
    rec = run_module._Record()
    rep = _publish_report(
        dropped_enrichments=[
            {"batch_id": "b1", "contract": "prices", "rows": 4, "columns": ["volume_exact"]},
            # rows lost any of the columns: the row total, never a count per column
            {"batch_id": "b2", "contract": "prices", "rows": 1, "columns": ["volume_exact", "x"]},
        ]
    )
    rec.published(rep)
    rec.published(rep)
    assert rec.publish["dropped_enrichments"] == 10
    assert rec.publish["skipped_rows"] == 4


def test_no_dropped_enrichment_adds_no_count():
    rec = run_module._Record()
    rec.published(_publish_report())  # open-data-store 0.5: no such field
    rec.published(_publish_report(dropped_enrichments=[]))
    assert "dropped_enrichments" not in rec.publish


def test_report_carries_dropped_enrichment_counts(daily_world, monkeypatch):
    # what open-data-store 0.6.0 adds to a publish reaches the daily report, which validates
    w = daily_world
    w.catch_up(w.cal.due[-2])
    real = run_module._Record.published
    drop = _publish_report(
        published=[],
        skipped_rows=0,
        dropped_enrichments=[
            {"batch_id": "b", "contract": "prices", "rows": 1, "columns": ["volume_exact"]}
        ],
    )

    def with_drop(self, rep):
        real(self, rep)
        real(self, drop)

    monkeypatch.setattr(run_module._Record, "published", with_drop)
    result = w.run()
    assert (result.outcome, result.exit_code) == ("ok", 0)
    assert _report(w)["publish"]["dropped_enrichments"] >= 1
