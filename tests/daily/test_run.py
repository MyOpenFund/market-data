"""The daily run end to end: fake Massive, Tiingo and ntfy transports, a file-catalogue store.

Every name, FIGI and price is made up (``conftest.daily_world``). No real network call is made:
``no_network`` makes any real HTTP transport raise."""

from __future__ import annotations

import csv
from collections import Counter
from datetime import UTC, datetime, timedelta

import httpx
import pyarrow.compute as pc
import pytest

from market_data.daily import run as run_module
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
    assert (night2.outcome, night2.exit_code) == ("degraded", 1)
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
    assert (result.outcome, result.exit_code) == ("degraded", 1)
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
    assert w.run().exit_code == 1  # the run says degraded; --allow-degraded maps it in the CLI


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
    assert (first.outcome, first.exit_code) == ("error", 2)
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
    assert (result.outcome, result.exit_code) == ("error", 2)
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
    assert result.exit_code in (0, 1)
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
    assert (result.outcome, result.exit_code) == ("error", 2)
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
    assert result.exit_code == 2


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
    assert result.exit_code == 1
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
    assert (result.outcome, result.exit_code) == ("degraded", 1)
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
    assert (result.outcome, result.exit_code) == ("error", 2)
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
    assert (result.outcome, result.exit_code) == ("degraded", 1)
    assert "composition_stale" in _report(w)["reasons"]


def test_no_members_guard(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    result = w.run(verdict_indices=("IDX1", "IDX2"))  # IDX2: no member at all
    assert result.exit_code == 1
    assert "no_members" in _report(w)["reasons"]


def test_catchup_too_large_is_an_error(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-3])
    result = w.run(max_catchup_sessions=1)  # two sessions to do
    assert (result.outcome, result.exit_code) == ("error", 2)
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
    assert (result.outcome, result.exit_code) == ("error", 2)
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
    assert result.exit_code == 1  # the gap stays unexplained
    report = _report(w)
    assert "tiingo_budget" in report["notes"]
    assert "tiingo_state_unreadable" not in report["notes"]
    assert report["fallback"]["skipped_budget"] == 1 and w.tiingo.requests == []


def test_fallback_state_unreadable_is_noted(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    state = _quota_file(w, "not json")
    assert w.run(deps=w.deps(state_dir=state)).exit_code == 1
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
    assert (result.outcome, result.exit_code) == ("error", 2)
    assert [m["priority"] for m in w.ntfy.sent] == ["urgent"]  # never the invalid content
    report = _report(w)
    assert report["error"] == "ValueError" and report["gaps"] == []


def test_failing_clock_is_an_error_report(daily_world):
    w = daily_world

    def broken():
        raise RuntimeError("clock")

    result = w.run(deps=w.deps(now=broken))
    assert (result.outcome, result.exit_code) == ("error", 2)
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
    old = (datetime.now(UTC) - timedelta(days=10)).isoformat()
    for sidecar in w.paths["archive"].rglob("symbols/*.json"):
        if b'"active": "false"' in sidecar.with_suffix(".bin").read_bytes():
            meta = _json.loads(sidecar.read_text())
            sidecar.write_text(_json.dumps({**meta, "fetched_at": old}))
    assert w.run().exit_code == 0  # the active list is fresh, the inactive one 10 days old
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
    assert (result.outcome, result.exit_code) == ("error", 2)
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
    assert w.run().exit_code == 2
    report = _report(w)
    assert report["sessions_done"] == [w.cal.due[-1].isoformat()]
    assert report["publish"]["batches"] > 0 and report["steps"]
    assert report["gaps"] == [] and report["counts"] == {}
