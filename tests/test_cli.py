import json
import shutil
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from open_data_store.config import StoreConfig
from open_data_store.contracts.standard.market import INDEX_SNAPSHOTS as SNAPSHOTS
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS, MARKET_CONTRACTS
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.lake import connect
from open_data_store.market.asof import sessions
from open_data_store.market.returns import resolve_actions, resolve_prices, total_return
from open_data_store.market.store import load_market_inputs
from open_data_store.publisher import approve_contract, publish_pending
from open_data_store.reader import Store
from open_data_store.sources import (
    SourceInfo,
    discover_sources,
    infos_from_table,
    published_sources,
    sources_table,
)
from open_data_store.writer.batch import write_batch
from wikipedia_pages import Wikipedia, changes_html, members_html

from market_data import api, cli, pipeline
from market_data.adapters._quota import STATE_DIR_ENV
from market_data.archive import RawArchive
from market_data.cli import EXIT_DEGRADED, EXIT_ERROR, EXIT_OK, main, make_wikipedia
from market_data.compositions.pages import INDEX_PAGES, Change
from market_data.compositions.timeline import load_corrections
from market_data.reports import RunSummary

HISTORY = Path(__file__).parent / "fixtures" / "history_file"
SALT = "synthetic-test-salt-0123456789"
HISTORY_AS_OF = datetime(2020, 4, 10, tzinfo=UTC)
NOW = datetime(2025, 6, 10, 12, 0, tzinfo=UTC)
I1 = "mof:" + "1" * 32


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Every path in tmp_path; a store with the six market contracts and ``sources`` approved."""
    paths = {
        "archive": tmp_path / "archive",
        "reports": tmp_path / "reports",
        "store": tmp_path / "store",
        "export": tmp_path / "export",
    }
    shutil.copytree(HISTORY, paths["export"])
    cfg = StoreConfig(data_root=paths["store"], catalog=str(tmp_path / "meta.ducklake"))
    for c in (*MARKET_CONTRACTS, SOURCES):
        approve_contract(cfg, c, "test")
    monkeypatch.setenv("MOF_MARKET_ARCHIVE", str(paths["archive"]))
    monkeypatch.setenv("MOF_MARKET_REPORTS", str(paths["reports"]))
    monkeypatch.setenv("OPEN_DATA_STORE_DATA_ROOT", str(paths["store"]))
    monkeypatch.setenv("OPEN_DATA_STORE_CATALOG", cfg.catalog)
    monkeypatch.setenv("MOF_MARKET_TOKEN_SALT", SALT)
    monkeypatch.setenv("MOF_MARKET_ADAPTERS", "tiingo")
    monkeypatch.setenv(STATE_DIR_ENV, "off")
    for var in ("MOF_MARKET_MANUAL_MAPPING", "TIINGO_API_KEY", "MASSIVE_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    paths["cfg"] = cfg
    paths["root"] = tmp_path
    return paths


def tree(root: Path) -> list[tuple[str, int]]:
    return sorted(
        (p.relative_to(root).as_posix(), p.stat().st_size) for p in root.rglob("*") if p.is_file()
    )


@pytest.fixture
def run(env):
    """main() with "{name}" placeholders filled from env."""

    def call(*argv: str) -> int:
        return main([a.format(**{k: v for k, v in env.items() if k != "cfg"}) for a in argv])

    return call


HISTORY_ARGS = ("load-history", "--dir", "{export}", "--max-non-session-share", "0.5")


# --- dry runs ----------------------------------------------------------------------------------


def test_every_dry_run_writes_nothing(env, run, capsys):
    before = tree(env["root"])
    assert run(*HISTORY_ARGS) == EXIT_OK
    assert (
        run(
            "fetch",
            "--source",
            "tiingo",
            "--from",
            "2025-06-02",
            "--to",
            "2025-06-06",
            "--symbols",
            "AAA",
            "BBB",
        )
        == EXIT_OK
    )
    assert run("map", "--no-existing") == EXIT_OK
    assert run("build", "--source", "tiingo", "--all-symbols", "--allow-degraded") == EXIT_OK
    assert run("report", "--allow-degraded") == EXIT_OK
    assert tree(env["root"]) == before
    out = capsys.readouterr().out
    assert "load-history: ok (dry run)" in out
    assert "would request prices AAA 2025-06-02..2025-06-06" in out
    assert "requests=2" in out and "50 an hour" in out
    assert "map: ok (dry run)" in out
    assert "build: degraded (dry run)" in out
    assert "report: degraded (dry run)" in out


def test_build_dry_run_writes_nothing(env, run, monkeypatch):
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo())
    assert (
        run(
            "fetch",
            "--write",
            "--source",
            "tiingo",
            "--from",
            "2025-06-02",
            "--to",
            "2025-06-06",
            "--symbols",
            "AAA",
        )
        == EXIT_OK
    )
    ids = env["root"] / "ids.parquet"
    pq.write_table(identifiers({"tiingo:AAA": I1}), ids)
    before = tree(env["root"])
    assert run("build", "--source", "tiingo", "--identifiers", str(ids)) == EXIT_OK
    assert tree(env["root"]) == before


def test_load_history_dry_run_needs_no_landing(env, run, monkeypatch):
    monkeypatch.delenv("OPEN_DATA_STORE_DATA_ROOT")
    assert run(*HISTORY_ARGS) == EXIT_OK


# --- write round trips -------------------------------------------------------------------------


def test_history_round_trip_into_the_store(env, run, capsys):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    landing = env["store"] / "landing"
    written = {p.parent.parent.name for p in landing.rglob("batch.json")}
    assert written == {
        "prices_v1",
        "corporate_actions_v1",
        "vendor_total_return_v1",
        "index_snapshots_v1",
        "fetch_log_v1",
        "sources_v1",
    }
    manifests = [json.loads(p.read_text()) for p in landing.rglob("batch.json")]
    assert {m["producer"] for m in manifests} == {"market-data"}
    runs = env["reports"] / "runs"
    (load_run,) = runs.iterdir()
    assert (load_run / "observations.parquet").is_file()
    assert (load_run / "spans.parquet").is_file()

    code = run("map", "--write", "--no-existing")
    assert code in (EXIT_OK, EXIT_DEGRADED)
    assert (landing / "instrument_identifiers_v1").is_dir()
    map_run = next(p for p in runs.iterdir() if p.name.endswith("-map"))
    assert (map_run / "mapping_unresolved.parquet").is_file()

    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        m = load_market_inputs(store, as_of=HISTORY_AS_OF)
    assert m.prices.num_rows and m.identifiers.num_rows
    rp = resolve_prices(m.prices, m.identifiers, as_of=HISTORY_AS_OF, precedence=())
    ra = resolve_actions(m.actions, m.identifiers, as_of=HISTORY_AS_OF, precedence=())
    assert rp.num_rows
    assert all(i.startswith("mof:") for i in rp["instrument_id"].to_pylist())
    days = rp["session_date"].to_pylist()
    tr = total_return(rp, ra, sessions("XNYS", min(days), max(days)))
    assert tr.num_rows == rp.num_rows

    capsys.readouterr()
    code = run("report", "--write", "--allow-degraded")
    assert code == EXIT_OK
    reports = sorted(env["reports"].glob("*-report.json"))
    assert len(reports) == 1
    data = json.loads(reports[0].read_text())
    assert data["file_load"] is not None and data["mapping"] is not None
    assert data["written"]["prices"] > 0 and data["written"]["instrument_identifiers"] > 0
    text = reports[0].read_text() + reports[0].with_suffix(".md").read_text()
    for label in ("AAA UN Equity", "Alpha Fake Corp", "BBG000FAKC01"):
        assert label not in text


def test_second_map_reads_the_published_identifiers(env, run):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    run("map", "--write", "--no-existing")
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        first = set(store.read_asof("instrument_identifiers")["instrument_id"].to_pylist())
    # default existing = the store: no id is minted again
    run("map", "--write")
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        second = set(store.read_asof("instrument_identifiers")["instrument_id"].to_pylist())
    assert second == first


@pytest.mark.parametrize("again", [("map", "--write"), ("map", "--write", "--no-existing")])
def test_map_write_is_refused_while_identifiers_wait_in_the_landing(env, run, capsys, again):
    """Two writing maps before one publish: the second does not see the first's new ids and
    would mint others for the same companies."""
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    before = tree(env["root"])
    capsys.readouterr()
    assert run(*again) == EXIT_ERROR
    assert "instrument_identifiers batch is waiting" in capsys.readouterr().err
    assert tree(env["root"]) == before  # nothing written: no batch, no run record
    assert run("map", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)  # a dry run still computes
    assert publish_pending(env["cfg"]).exit_code == 0
    assert run("map", "--write") in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        rows = store.read_asof("instrument_identifiers").to_pylist()
    holders: dict[str, set[str]] = {}
    for r in rows:
        if r["id_scheme"] == "composite_figi":
            holders.setdefault(r["id_value"], set()).add(r["instrument_id"])
    assert holders and all(len(ids) == 1 for ids in holders.values())


def test_map_write_ignores_an_unfinished_identifiers_batch(env, run):
    """What an interrupted writer leaves (``.tmp-``) never reaches the store: no refusal."""
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    waiting = env["store"] / "landing" / INSTRUMENT_IDENTIFIERS.table_name
    (waiting / ".tmp-interrupted").mkdir(parents=True)
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)


def _published_ids(env) -> list[str]:
    with Store.open(env["cfg"]) as store:
        return sorted(store.read_asof("instrument_identifiers")["instrument_id"].to_pylist())


def test_no_existing_on_a_populated_store_is_refused(env, run, capsys):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    run("map", "--write", "--no-existing")
    assert publish_pending(env["cfg"]).exit_code == 0
    first = _published_ids(env)
    assert first
    before = tree(env["root"])
    capsys.readouterr()
    assert run("map", "--write", "--no-existing") == EXIT_ERROR
    err = capsys.readouterr().err
    assert "--no-existing" in err and "--allow-remint" in err
    assert tree(env["root"]) == before  # nothing written: no landing, no run record
    assert _published_ids(env) == first


def test_no_existing_on_an_empty_store_still_maps(env, run):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0
    assert _published_ids(env)


def test_allow_remint_overrides_the_guard(env, run):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    run("map", "--write", "--no-existing")
    assert publish_pending(env["cfg"]).exit_code == 0
    first = set(_published_ids(env))
    code = run("map", "--write", "--no-existing", "--allow-remint")
    assert code in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0
    assert set(_published_ids(env)) - first  # new ids minted, as asked


def test_allow_remint_needs_no_existing(env, run, capsys):
    assert run("map", "--allow-remint") == EXIT_ERROR
    assert "--allow-remint" in capsys.readouterr().err


def test_map_without_existing_evidence_is_refused(env, run, monkeypatch, capsys):
    monkeypatch.delenv("OPEN_DATA_STORE_CATALOG")
    assert run("map") == EXIT_ERROR
    assert "OPEN_DATA_STORE_CATALOG" in capsys.readouterr().err


def test_tiingo_fetch_build_round_trip(env, run, monkeypatch, capsys):
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo())
    assert (
        run(
            "fetch",
            "--write",
            "--source",
            "tiingo",
            "--from",
            "2025-06-02",
            "--to",
            "2025-06-06",
            "--symbols",
            "AAA",
            "BBB",
        )
        == EXIT_OK
    )
    archive = RawArchive(env["archive"])
    assert archive.symbols("tiingo", "prices") == ["AAA", "BBB"]
    assert "fetch: ok source=tiingo fetches=2 ok=2" in capsys.readouterr().out

    ids = env["root"] / "ids.parquet"
    pq.write_table(identifiers({"tiingo:AAA": I1}), ids)
    assert run("build", "--write", "--source", "tiingo", "--identifiers", str(ids)) == EXIT_OK
    assert "symbols=1" in capsys.readouterr().out
    # the mapping is map's job: publish this one by hand
    write_batch(
        INSTRUMENT_IDENTIFIERS,
        pq.read_table(ids),
        landing_root=env["store"] / "landing",
        run_id="ids",
        producer="test",
    )
    assert publish_pending(env["cfg"]).exit_code == 0

    with Store.open(env["cfg"]) as store:
        out = api.prices(
            [I1],
            date(2025, 6, 2),
            date(2025, 6, 6),
            profile="server",
            store=store,
            as_of=NOW,
        )
        log = store.read_asof("fetch_log", NOW)
    assert out["close"].to_pylist() == [100.0, 101.0, 100.0, 51.0, 52.0]
    assert log["source_symbol"].to_pylist() == ["AAA"]  # BBB is not mapped: not built


def test_build_refuses_an_unmapped_source(env, run, capsys):
    assert run("build", "--source", "tiingo") == EXIT_ERROR
    assert "--all-symbols" in capsys.readouterr().err


def test_fetch_write_needs_reports(env, run, monkeypatch, capsys):
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo())
    monkeypatch.delenv("MOF_MARKET_REPORTS")
    code = run("fetch", "--write", "--source", "tiingo", "--date", "2025-06-02", "--symbols", "A")
    assert code == EXIT_ERROR
    assert not env["archive"].exists()


def test_fetch_failure_archives_the_error_then_reports(env, run, monkeypatch):
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo(fail=True))
    code = run("fetch", "--write", "--source", "tiingo", "--date", "2025-06-02", "--symbols", "A")
    assert code == EXIT_ERROR
    (only,) = RawArchive(env["archive"]).history("tiingo", "A", "prices")
    assert only.status == "error"
    (report,) = env["reports"].glob("*-report.json")
    assert json.loads(report.read_text())["error"] == "TiingoError"


def test_fetch_argument_errors(env, run):
    assert run("fetch", "--source", "tiingo", "--date", "2025-06-02") == EXIT_ERROR
    assert (
        run(
            "fetch",
            "--source",
            "tiingo",
            "--date",
            "2025-06-02",
            "--from",
            "2025-06-02",
            "--to",
            "2025-06-03",
            "--symbols",
            "A",
        )
        == EXIT_ERROR
    )
    assert (
        run(
            "fetch",
            "--source",
            "massive",
            "--kind",
            "actions",
            "--date",
            "2025-06-02",
            "--symbols",
            "A",
        )
        == EXIT_ERROR
    )


# --- exit codes and error reports --------------------------------------------------------------


def test_exit_codes(env, run, capsys):
    assert (EXIT_OK, EXIT_ERROR, EXIT_DEGRADED) == (0, 1, 3)  # the doctrine shared with ods
    assert run(*HISTORY_ARGS) == EXIT_OK
    assert run("build", "--source", "tiingo", "--all-symbols") == EXIT_DEGRADED
    assert run("build", "--source", "tiingo", "--all-symbols", "--allow-degraded") == EXIT_OK
    assert run("load-history", "--dir", "{root}/missing") == EXIT_ERROR
    usage = ("build", "--source", "tiingo", "--all-symbols", "--from", "2025-06-02")
    assert run(*usage) == EXIT_ERROR  # a UsageError, refused before any work
    with pytest.raises(SystemExit) as parsed:
        run("build", "--no-such-option")
    assert parsed.value.code == 2  # argparse's own usage error keeps its code
    lines = [x for x in capsys.readouterr().out.splitlines() if x]
    assert lines[1].startswith("build: degraded (dry run)")
    assert "reasons=fetch_logs_not_recorded" in lines[1]
    assert lines[3].startswith("load-history: error (dry run)")


def test_error_report_names_the_type_only(env, run, capsys):
    assert run("load-history", "--dir", "{root}/missing") == EXIT_ERROR
    (report,) = env["reports"].glob("*-report.json")
    data = json.loads(report.read_text())
    assert data["outcome"] == "error"
    assert data["error"].isidentifier()
    assert "missing" not in report.read_text()
    assert "missing" in capsys.readouterr().err  # the operator still sees why


def test_summarize_exception_yields_an_error_report(env, run, monkeypatch):
    real = pipeline.summarize

    def broken(run_id, **kw):
        if kw.get("error") is None:
            raise KeyError("a caller bug")
        return real(run_id, **kw)

    monkeypatch.setattr(pipeline, "summarize", broken)
    assert run(*HISTORY_ARGS) == EXIT_ERROR
    (report,) = env["reports"].glob("*-report.json")
    assert json.loads(report.read_text())["error"] == "KeyError"


def test_error_without_reports_dir_still_exits_2(env, run, monkeypatch, capsys):
    monkeypatch.delenv("MOF_MARKET_REPORTS")
    assert run("load-history", "--dir", "{root}/missing") == EXIT_ERROR
    assert "no error report written" in capsys.readouterr().err


def test_errored_piece_makes_the_report_an_error(env, run):
    assert run("load-history", "--write", "--dir", "{root}/missing") == EXIT_ERROR
    assert run("report", "--write") == EXIT_ERROR


def test_report_merges_newest_piece_per_step_and_source(env, run, monkeypatch):
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo())
    fetch = ("fetch", "--write", "--source", "tiingo", "--date", "2025-06-02", "--symbols")
    assert run(*fetch, "AAA") == EXIT_OK
    assert run(*fetch, "BBB") == EXIT_OK
    reports = env["reports"]
    result = pipeline.report(reports, run_id="r1", started_at=NOW, write=False)
    assert result.counts == {"pieces": 1}  # the newest fetch of tiingo
    assert result.summary.fetches == {"prices": {"tiingo": 1}}
    ids = env["root"] / "ids.parquet"
    pq.write_table(identifiers({"tiingo:AAA": I1, "tiingo:BBB": "mof:" + "2" * 32}), ids)
    assert run("build", "--write", "--source", "tiingo", "--identifiers", str(ids)) == EXIT_OK
    result = pipeline.report(reports, run_id="r2", started_at=NOW, write=False)
    assert result.counts == {"pieces": 1}  # the build supersedes the fetch pieces
    assert result.summary.fetches == {"prices": {"tiingo": 2}}
    assert isinstance(result.summary, RunSummary)


# --- pipeline helpers --------------------------------------------------------------------------


def test_plan_fetch_massive_and_closed_sessions():
    plan = pipeline.plan_fetch(
        "massive", "prices", [], date(2025, 6, 6), date(2025, 6, 10), now=NOW
    )
    # Friday and Monday closed; Tuesday 2025-06-10 closes at 20:00 UTC, after NOW
    assert [r.requested_from for r in plan.requests] == [date(2025, 6, 6), date(2025, 6, 9)]
    assert {r.source_symbol for r in plan.requests} == {"*"}
    assert "5 a minute" in plan.quota
    with pytest.raises(ValueError, match="history"):
        pipeline.plan_fetch("massive", "prices", [], date(2020, 1, 2), None, now=NOW)
    with pytest.raises(ValueError, match="tiingo"):
        pipeline.plan_fetch("yahoo", "prices", ["A"], date(2025, 6, 6), None, now=NOW)
    assert len(pipeline.plan_fetch("massive", "symbols", [], None, None, now=NOW).requests) == 2


def test_mapped_symbols_reads_latest_open_windows():
    t = identifiers({"tiingo:AAA": I1, "tiingo:BBB": I1, "massive:CCC": I1})
    later = datetime(2025, 6, 9, tzinfo=UTC)
    closed = identifiers({"tiingo:BBB": I1}, valid_to=date(2000, 1, 1), known_at=later)
    both = pa.concat_tables([t, closed])
    assert pipeline.mapped_symbols(both, "tiingo") == ["AAA"]
    assert pipeline.mapped_symbols(both, "massive") == ["CCC"]


def test_openfigi_series_skips_export_dated_and_observed():
    spans = pa.table(
        {
            "source_code": ["tiingo", "tiingo", "private_history", "massive"],
            "source_symbol": ["AAA", "BBB", "t_x", "*"],
            "first_date": pa.array([date(2025, 1, 1)] * 4, pa.date32()),
            "last_date": pa.array([date(2025, 2, 1)] * 4, pa.date32()),
        }
    )
    obs = pa.table(
        {
            "source_code": ["tiingo"],
            "source_symbol": ["BBB"],
            "id_scheme": ["composite_figi"],
            "id_value": ["BBG000FAKC02"],
        }
    )
    history = {"private_history": SourceInfo("private_history", "synthetic", origin="file")}
    declared = {**pipeline.declarations(), **history}
    assert pipeline.openfigi_series(obs, spans, sources=declared) == [("tiingo", "AAA")]


def test_landing_root():
    assert pipeline.landing_root("/x") == Path("/x")
    assert pipeline.landing_root(None, {"OPEN_DATA_STORE_DATA_ROOT": "/d"}) == Path("/d/landing")
    with pytest.raises(ValueError, match="OPEN_DATA_STORE_DATA_ROOT"):
        pipeline.landing_root(None, {})


# --- helpers -----------------------------------------------------------------------------------


def identifiers(
    mapping: dict[str, str],
    valid_to: date | None = None,
    known_at: datetime = datetime(2025, 6, 8, tzinfo=UTC),
) -> pa.Table:
    rows = [
        dict(
            instrument_id=inst,
            id_scheme="source_symbol",
            id_value=value,
            valid_to=valid_to,
            link_reason=None,
            known_at_basis="load_time",
            valid_date=date(2000, 1, 1),
            known_at=known_at,
            known_at_kind="collected",
            source_code=value.split(":")[0],
            source_doc_id=None,
        )
        for value, inst in mapping.items()
    ]
    return pa.Table.from_pylist(rows, schema=INSTRUMENT_IDENTIFIERS.schema)


def fake_tiingo(fail: bool = False):
    import httpx
    from test_api import KEY, PAYLOADS

    from market_data.adapters.tiingo import TiingoAdapter

    def answer(request):
        if fail:
            return httpx.Response(500)
        ticker = request.url.path.split("/")[3]
        return httpx.Response(200, content=json.dumps(PAYLOADS.get(ticker, [])).encode())

    return TiingoAdapter(
        KEY,
        transport=httpx.MockTransport(answer),
        state_dir=None,
        min_spacing_s=0,
        sleep=lambda s: None,
        max_retries=0,
        now=lambda: NOW,
    )


# --- review fixes: run records, fetch scope, coverage, vendor divergence ------------------------


def pieces(env) -> list[dict]:
    return [
        json.loads(p.read_text()) for p in sorted((env["reports"] / "runs").glob("*/summary.json"))
    ]


def test_failed_history_load_is_superseded_by_a_later_success(env, run):
    assert run("load-history", "--write", "--dir", "{root}/missing") == EXIT_ERROR
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    run("map", "--write", "--no-existing")
    assert [(p["step"], p["source"]) for p in pieces(env)][:2] == [
        ("load-history", None),  # no manifest: no source code to key it by
        ("load-history", "private_history"),
    ]
    code = run("report", "--write", "--allow-degraded")
    assert code == EXIT_OK
    (report,) = env["reports"].glob("*-report-report.json")
    data = json.loads(report.read_text())
    assert data["outcome"] != "error" and data["error"] is None


def massive_actions(source):
    from test_massive import Recorder, fixture, make, ok

    return make(
        Recorder(
            [
                ok(fixture("dividends_page1.json")),
                ok(fixture("dividends_page2.json")),
                ok(fixture("splits.json")),
            ]
        )
    )


def test_fetch_of_another_kind_is_judged_on_its_own_kind(env, run, monkeypatch, capsys):
    monkeypatch.setenv("MOF_MARKET_ADAPTERS", "massive")
    monkeypatch.setattr(cli, "make_adapter", massive_actions)
    argv = ("fetch", "--write", "--source", "massive", "--kind", "actions")
    assert run(*argv, "--from", "2026-11-20", "--to", "2026-11-23") == EXIT_OK
    assert "fetch: ok source=massive fetches=2" in capsys.readouterr().out
    assert [(p["step"], p["source"], p["kind"]) for p in pieces(env)] == [
        ("fetch", "massive", "actions")
    ]


def test_fetch_that_records_nothing_is_degraded(env, run, monkeypatch, capsys):
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo())
    # a Saturday: no session, no request
    argv = ("fetch", "--write", "--source", "tiingo", "--date", "2025-06-07", "--symbols", "AAA")
    assert run(*argv) == EXIT_DEGRADED
    assert "reasons=fetches_not_recorded" in capsys.readouterr().out


def test_fetch_pieces_keyed_by_kind(env, run, monkeypatch):
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo())
    assert (
        run("fetch", "--write", "--source", "tiingo", "--date", "2025-06-02", "--symbols", "AAA")
        == EXIT_OK
    )
    monkeypatch.setenv("MOF_MARKET_ADAPTERS", "massive")
    monkeypatch.setattr(cli, "make_adapter", massive_actions)
    argv = ("fetch", "--write", "--source", "massive", "--kind", "actions")
    assert run(*argv, "--from", "2026-11-20", "--to", "2026-11-23") == EXIT_OK
    result = pipeline.report(env["reports"], run_id="r", started_at=NOW, write=False)
    assert result.counts == {"pieces": 2}
    assert result.summary.fetches == {"prices": {"tiingo": 1}, "actions": {"massive": 2}}


def test_report_without_coverage_is_degraded(env, run, capsys):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert run("report") == EXIT_DEGRADED
    assert "coverage_not_run" in capsys.readouterr().out


def test_report_runs_the_store_coverage(env, run, capsys):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    run("map", "--write", "--no-existing")
    assert publish_pending(env["cfg"]).exit_code == 0
    capsys.readouterr()
    code = run(
        "report",
        "--write",
        "--allow-degraded",
        "--index",
        "IDX1",
        "--as-of",
        "2020-04-10T00:00:00+00:00",
    )
    assert code == EXIT_OK
    assert "coverage_not_run" not in capsys.readouterr().out
    (report,) = env["reports"].glob("*-report-report.json")
    data = json.loads(report.read_text())
    assert data["coverage"]["sessions"] > 0
    assert "coverage_not_run" not in data["reasons"]


def test_report_coverage_of_an_unknown_index_is_empty(env, run, capsys):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    assert run("report", "--index", "NOPE") == EXIT_DEGRADED
    assert "coverage_empty" in capsys.readouterr().out


def test_tiingo_build_checks_vendor_divergence(env, run, monkeypatch, capsys):
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo())
    assert (
        run(
            "fetch",
            "--write",
            "--source",
            "tiingo",
            "--from",
            "2025-06-02",
            "--to",
            "2025-06-06",
            "--symbols",
            "AAA",
        )
        == EXIT_OK
    )
    ids = env["root"] / "ids.parquet"
    pq.write_table(identifiers({"tiingo:AAA": I1}), ids)
    capsys.readouterr()
    assert run("build", "--write", "--source", "tiingo", "--identifiers", str(ids)) == EXIT_OK
    # the synthetic adjClose equals the raw close: the 2:1 split day diverges (the 0.5 dividend
    # day stays under the 1 % default threshold)
    assert "vendor_divergence=1" in capsys.readouterr().out
    (piece,) = [p for p in pieces(env) if p["step"] == "build"]
    assert piece["summary"]["quality"]["vendor_divergence"] == 1


def test_run_record_failure_after_landed_batches_exits_2(env, run, monkeypatch, capsys):
    def broken(reports, result):
        raise OSError("disk full")

    monkeypatch.setattr(pipeline, "save_piece", broken)
    assert run(*HISTORY_ARGS, "--write") == EXIT_ERROR
    err = capsys.readouterr().err
    assert "batches landed but run record not saved: OSError" in err
    assert list((env["store"] / "landing").rglob("batch.json"))


def test_history_artifacts_are_saved_before_batches(env, run, monkeypatch):
    def broken(*a, **kw):
        raise OSError("landing unavailable")

    monkeypatch.setattr(pipeline, "_write", broken)
    assert run(*HISTORY_ARGS, "--write") == EXIT_ERROR
    (load_run,) = [p for p in (env["reports"] / "runs").iterdir() if p.name.endswith("history")]
    assert (load_run / "observations.parquet").is_file()
    assert (load_run / "spans.parquet").is_file()


# --- re-review: usage errors, successful artifacts, record wording --------------------------------


def test_usage_error_leaves_no_record(env, run, monkeypatch, capsys):
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo())
    argv = ("fetch", "--write", "--source", "tiingo", "--kind", "actions", "--date", "2025-06-02")
    assert run(*argv, "--symbols", "AAA") == EXIT_ERROR
    assert "usage:" in capsys.readouterr().err
    assert not env["reports"].exists() and not env["archive"].exists()
    assert run("report", "--index", "IDX1", "--as-of", "2026-11-20T21:00:00") == EXIT_ERROR
    assert "UTC offset" in capsys.readouterr().err
    assert not env["reports"].exists()


def test_saved_artifacts_skip_failed_runs(env, run, monkeypatch):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    (good,) = pipeline.saved_artifacts(env["reports"], "load-history", "observations.parquet")

    def broken(*a, **kw):
        raise OSError("landing unavailable")

    monkeypatch.setattr(pipeline, "_write", broken)
    assert run(*HISTORY_ARGS, "--write") == EXIT_ERROR
    assert len(list((env["reports"] / "runs").iterdir())) == 2
    assert pipeline.saved_artifacts(env["reports"], "load-history", "observations.parquet") == [
        good
    ]


def test_record_wording(env, run, monkeypatch, capsys):
    def broken(reports, result):
        raise OSError("disk full")

    monkeypatch.setattr(pipeline, "save_piece", broken)
    monkeypatch.setattr(cli, "make_adapter", lambda source: fake_tiingo())
    argv = ("fetch", "--write", "--source", "tiingo", "--date", "2025-06-02", "--symbols", "AAA")
    assert run(*argv) == EXIT_ERROR
    assert "fetch: archive written but run record not saved: OSError" in capsys.readouterr().err
    assert run("load-history", "--write", "--dir", "{root}/missing") == EXIT_ERROR
    err = capsys.readouterr().err
    assert "load-history: error report written, but run record not saved: OSError" in err


# --- final review fix wave -----------------------------------------------------------------------

MASSIVE_FIXTURES = Path(__file__).parent / "fixtures" / "massive"


def archive_massive(env, name: str, kind: str, *, day: date | None = None, at=NOW) -> None:
    """Put one synthetic Massive fixture in the archive as a whole-market fetch."""
    from market_data.adapters.base import FetchResult

    payload = (MASSIVE_FIXTURES / name).read_bytes()
    RawArchive(env["archive"]).put(
        FetchResult("massive", "*", kind, day, day, at, "ok", payload, "application/json")
    )


def test_map_takes_a_history_load_and_archived_massive_symbols(env, run, monkeypatch, capsys):
    monkeypatch.setenv("MOF_MARKET_ADAPTERS", "massive")
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    archive_massive(env, "tickers_active.json", "symbols")
    archive_massive(env, "grouped_daily.json", "prices", day=date(2026, 11, 20))
    capsys.readouterr()
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    assert "map: error" not in capsys.readouterr().out
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        values = set(store.read_asof("instrument_identifiers")["id_value"].to_pylist())
    assert "massive:AAA" in values  # the provider series mapped next to the history's
    assert any(v.startswith("private_history:") for v in values)


def test_archive_observations_latest_fetch_wins_per_label():
    from market_data.adapters.base import FetchResult
    from market_data.adapters.massive import MassiveAdapter
    from market_data.archive import MemoryArchive

    def tickers(row):
        return json.dumps({"status": "OK", "results": [row]}).encode()

    base = {"ticker": "ABC", "market": "stocks", "composite_figi": "BBG000SYNX01"}
    archive = MemoryArchive()
    for at, row in (
        (datetime(2024, 3, 1, tzinfo=UTC), {**base, "active": True}),
        (datetime(2024, 5, 1, tzinfo=UTC), {**base, "active": False,
                                             "delisted_utc": "2024-04-15T00:00:00Z"}),
    ):  # fmt: skip
        archive.put(
            FetchResult("massive", "*", "symbols", None, None, at, "ok", tickers(row), "a/json")
        )
    obs = pipeline.archive_observations(archive, MassiveAdapter("k"))
    rows = obs.to_pylist()
    assert [(r["id_scheme"], r["valid_to"]) for r in rows] == [
        ("ticker", date(2024, 4, 16)),
        ("composite_figi", date(2024, 4, 16)),
    ]


# A recycled ticker: FFF's old holder died in 2024 (inactive list), a new company listed under
# FFF in 2025 (active list). Both lists come from one symbols fetch.
FFF_NEW = {"ticker": "FFF", "market": "stocks", "active": True, "name": "Synthetic New Phi",
           "composite_figi": "BBG000SYNF02", "list_date": "2025-01-02"}  # fmt: skip
FFF_OLD = {"ticker": "FFF", "market": "stocks", "active": False, "name": "Synthetic Old Phi",
           "composite_figi": "BBG000SYNF01", "list_date": "2010-01-04",
           "delisted_utc": "2024-06-28T00:00:00Z"}  # fmt: skip


def massive_symbols_fetch() -> list:
    """The symbols fetch of a (fake-transport) Massive adapter: active list, then inactive."""
    import httpx

    from market_data.adapters.massive import MassiveAdapter

    def answer(request):
        row = FFF_NEW if request.url.params["active"] == "true" else FFF_OLD
        return httpx.Response(200, json={"status": "OK", "results": [row]})

    tick = iter(range(10**6))
    with MassiveAdapter(
        "synthetic-massive-key",
        transport=httpx.MockTransport(answer),
        sleep=lambda s: None,
        clock=lambda: next(tick) * 100.0,
    ) as adapter:
        return list(adapter.fetch("symbols", [], None, None))


def in_order(results: list, inactive_first: bool) -> list:
    """The two list fetches with their fetched_at swapped when ``inactive_first``."""
    from dataclasses import replace

    active, inactive = results
    if not inactive_first:
        return [active, inactive]
    return [replace(inactive, fetched_at=active.fetched_at),
            replace(active, fetched_at=inactive.fetched_at)]  # fmt: skip


def ticker_rows(obs: pa.Table) -> list[tuple]:
    return sorted(
        (r["source_symbol"], r["id_value"], r["valid_date"], r["valid_to"])
        for r in obs.to_pylist()
        if r["id_scheme"] in ("ticker", "composite_figi")
    )


def test_archive_observations_keep_both_lists_of_one_fetch():
    from market_data.adapters.massive import MassiveAdapter
    from market_data.archive import MemoryArchive

    results = massive_symbols_fetch()
    assert results[0].fetched_at < results[1].fetched_at
    found = []
    for inactive_first in (False, True):
        archive = MemoryArchive()
        for r in in_order(results, inactive_first):
            archive.put(r)
        found.append(ticker_rows(pipeline.archive_observations(archive, MassiveAdapter("k"))))
    # the active holder keeps its open ticker label, the dead one its dated label
    assert found[0] == [
        ("FFF", "BBG000SYNF01", date(2010, 1, 4), date(2024, 6, 29)),
        ("FFF", "BBG000SYNF02", date(2025, 1, 2), None),
        ("FFF", "FFF", date(2010, 1, 4), date(2024, 6, 29)),
        ("FFF", "FFF", date(2025, 1, 2), None),
    ]
    assert found[1] == found[0]  # whichever list was archived first


def test_archive_observations_newer_fetch_of_a_list_replaces_the_older():
    """I6 still holds per list: FFF's old holder listed active, then the next night's lists
    say it died (inactive) and the active list no longer has it."""
    from dataclasses import replace

    from market_data.adapters.massive import MassiveAdapter
    from market_data.archive import MemoryArchive

    active, inactive = massive_symbols_fetch()
    old_active = json.dumps({"status": "OK", "results": [{**FFF_OLD, "active": True,
                                                          "delisted_utc": None}]})  # fmt: skip
    body = json.loads(active.payload)
    archive = MemoryArchive()
    archive.put(
        replace(
            active,
            fetched_at=datetime(2024, 3, 1, tzinfo=UTC),
            payload=json.dumps({**body, "results": json.loads(old_active)["results"]}).encode(),
        )
    )
    archive.put(replace(active, payload=json.dumps({**body, "results": []}).encode(),
                        status="empty"))  # fmt: skip
    archive.put(inactive)
    rows = ticker_rows(pipeline.archive_observations(archive, MassiveAdapter("k")))
    assert rows == [
        ("FFF", "BBG000SYNF01", date(2010, 1, 4), date(2024, 6, 29)),
        ("FFF", "FFF", date(2010, 1, 4), date(2024, 6, 29)),
    ]


def test_archive_observations_unnamed_list_fetch_is_replaced_by_any_newer_fetch():
    """A symbols fetch archived before the payload named its list (or by an adapter without
    ``symbols_list``) is replaced by any newer fetch, and replaces any older one."""
    from dataclasses import replace

    from market_data.adapters.massive import MassiveAdapter
    from market_data.archive import MemoryArchive

    active, inactive = massive_symbols_fetch()
    legacy = json.dumps({"status": "OK", "results": [{**FFF_OLD, "active": True,
                                                      "delisted_utc": None}]})  # fmt: skip
    for at in (datetime(2024, 3, 1, tzinfo=UTC), datetime(2030, 1, 1, tzinfo=UTC)):
        archive = MemoryArchive()
        archive.put(replace(active, fetched_at=at, payload=legacy.encode()))
        archive.put(active)
        archive.put(inactive)
        rows = ticker_rows(pipeline.archive_observations(archive, MassiveAdapter("k")))
        if at.year == 2024:  # older: the named lists replace it
            assert ("FFF", "FFF", date(2010, 1, 4), None) not in rows
            assert len(rows) == 4
        else:  # newer: it replaces both named lists, except a label only they hold
            assert ("FFF", "FFF", date(2010, 1, 4), None) in rows
            assert ("FFF", "BBG000SYNF02", date(2025, 1, 2), None) in rows


@pytest.mark.parametrize("inactive_first", [False, True])
def test_recycled_ticker_resolves_to_its_active_holder(env, run, monkeypatch, inactive_first):
    from market_data.adapters.base import FetchResult

    monkeypatch.setenv("MOF_MARKET_ADAPTERS", "massive")
    archive = RawArchive(env["archive"])
    for r in in_order(massive_symbols_fetch(), inactive_first):
        archive.put(r)
    days = (date(2025, 6, 2), date(2025, 6, 3))
    for i, day in enumerate((date(2024, 6, 27), *days)):  # the old holder's last price first
        stamp = int(datetime(day.year, day.month, day.day, 20, tzinfo=UTC).timestamp() * 1000)
        bar = {"T": "FFF", "o": 30.0 + i, "h": 30.0 + i, "l": 30.0 + i, "c": 30.0 + i, "v": 900,
               "t": stamp}  # fmt: skip
        body = {"status": "OK", "adjusted": False, "results": [bar]}
        archive.put(
            FetchResult("massive", "*", "prices", day, day, NOW, "ok",
                        json.dumps(body).encode(), "application/json")
        )  # fmt: skip
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0
    assert run("build", "--write", "--source", "massive") in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        ids = store.read_asof("instrument_identifiers").to_pylist()
        holder = {
            r["instrument_id"]
            for r in ids
            if r["id_scheme"] == "composite_figi" and r["id_value"] == "BBG000SYNF02"
        }.pop()
        dead = {
            r["instrument_id"]
            for r in ids
            if r["id_scheme"] == "composite_figi" and r["id_value"] == "BBG000SYNF01"
        }.pop()
        labels = {
            (r["instrument_id"], r["valid_to"])
            for r in ids
            if r["id_scheme"] == "ticker" and r["id_value"] == "FFF"
        }
        assert labels == {(holder, None), (dead, date(2024, 6, 29))}
        out = api.prices(
            ["FFF"],
            days[0],
            days[1],
            profile="server",
            store=store,
            as_of=NOW,
            source="massive",
        )
    assert set(out["instrument_id"].to_pylist()) == {holder}
    assert out["close"].to_pylist() == [31.0, 32.0]


def open_windows(cfg) -> list[tuple]:
    from open_data_store.market.asof import latest

    with Store.open(cfg) as store:
        ids = store.read_asof("instrument_identifiers")
    rows = latest(ids, INSTRUMENT_IDENTIFIERS.natural_key).to_pylist()
    return sorted(
        (r["instrument_id"], r["id_value"], r["valid_date"], r["valid_to"])
        for r in rows
        if r["id_scheme"] == "source_symbol"
        and (r["valid_to"] is None or r["valid_to"] > r["valid_date"])
    )


def test_restated_load_keeps_the_spans_of_the_full_snapshot_table(env, run):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0
    before = open_windows(env["cfg"])
    published = env["root"] / "published_snapshots.parquet"
    with Store.open(env["cfg"]) as store:
        pq.write_table(store.read_asof("index_snapshots"), published)
    assert run(*HISTORY_ARGS, "--write", "--previous-snapshots", str(published)) == EXIT_OK
    first, second = sorted((env["reports"] / "runs").glob("*-load-history"))
    assert pq.read_table(second / "spans.parquet").equals(pq.read_table(first / "spans.parquet"))
    assert run("map", "--write") in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0
    assert open_windows(env["cfg"]) == before


JAN = date(2020, 1, 31)  # IDX1's first snapshot in the fixture export: AAA, BBB, DDD and EEE


def snapshot_rows(capsys) -> int:
    """The ``index_snapshots`` count of the last load's line."""
    line = capsys.readouterr().out.strip().splitlines()[-1]
    return int(dict(p.split("=", 1) for p in line.split() if "=" in p)["index_snapshots"])


@pytest.mark.parametrize(
    ("drop", "add"),
    [(["DDD UQ Equity"], ["FFF UN Equity"]), (["DDD UQ Equity"], []), ([], ["FFF UN Equity"])],
    ids=["swap", "drop", "add"],
)
def test_corrected_past_composition_is_dated_at_its_load(env, run, capsys, drop, add):
    """A later export corrects a published composition: the past reads as it was published, the
    present as corrected, whether or not the number of members changes."""
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    corrected_from = datetime.now(UTC)
    path = env["export"] / "index_snapshots.csv"
    head, *lines = path.read_text().splitlines()
    gone = {f"{JAN},IDX1,{m}," for m in drop}
    assert gone <= set(lines)
    lines = [x for x in lines if x not in gone] + [f"{JAN},IDX1,{m}," for m in add]
    path.write_text("\n".join([head, *lines]) + "\n")
    set_manifest(env, export_time="2020-04-05T18:00:00+00:00")
    capsys.readouterr()
    assert run(*HISTORY_ARGS) == EXIT_OK  # a dry run counts the rows a write lands
    dry = snapshot_rows(capsys)
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert snapshot_rows(capsys) == dry
    done = publish_pending(env["cfg"])
    assert done.exit_code == 0 and not done.quarantined

    def members(as_of: datetime) -> list[dict]:
        with Store.open(env["cfg"]) as store:
            rows = store.read_asof("index_snapshots", as_of).to_pylist()
        return [
            r
            for r in rows
            if (r["valid_date"], r["index_code"]) == (JAN, "IDX1") and r["is_member"]
        ]

    then, now = members(corrected_from), members(datetime.now(UTC))
    assert len(then) == 4 and {r["snapshot_size"] for r in then} == {4}
    size = 4 - len(drop) + len(add)
    assert len(now) == size and {r["snapshot_size"] for r in now} == {size}
    symbols = [{r["source_symbol"] for r in rows} for rows in (then, now)]
    assert len(symbols[0] - symbols[1]) == len(drop) and len(symbols[1] - symbols[0]) == len(add)


def test_identical_reload_lands_no_snapshot(env, run, capsys):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert snapshot_rows(capsys) == 21
    assert publish_pending(env["cfg"]).exit_code == 0
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert snapshot_rows(capsys) == 0
    assert pending(env["store"] / "landing", "index_snapshots_v1") == []


def test_previous_snapshots_file_wins_over_the_store(env, run, capsys):
    """``--previous-snapshots`` stays the operator's explicit choice: the store is not read."""
    from open_data_store.contracts.standard.market import INDEX_SNAPSHOTS

    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    empty = env["root"] / "none.parquet"
    pq.write_table(INDEX_SNAPSHOTS.schema.empty_table(), empty)
    capsys.readouterr()
    assert run(*HISTORY_ARGS, "--previous-snapshots", str(empty)) == EXIT_OK
    assert snapshot_rows(capsys) == 21


def test_history_delisting_is_corroborated_by_its_fetch_log(env, run):
    from open_data_store.market.coverage import delisting_exits
    from open_data_store.market.membership import membership_intervals

    from market_data.quality import fetch_coverage

    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0
    files = frozenset({"private_history"})  # the fixture export's code
    as_of = datetime.now(UTC)  # the history's fetch log is known at its load
    with Store.open(env["cfg"]) as store:
        result = pipeline.store_coverage(store, index_code="IDX1", as_of=as_of)
        m = load_market_inputs(store, as_of=as_of)
    bbb = {
        r["instrument_id"]
        for r in m.identifiers.to_pylist()
        if r["id_scheme"] == "export_member_id" and r["id_value"] == "BBB UW Equity"
    }.pop()
    # BBB, dead on 2020-02-14, is still a member until the 2020-02-29 snapshot
    tail = [r for r in result.per_member.to_pylist() if r["instrument_id"] == bbb]
    assert {r["reason"] for r in tail if r["session_date"] > date(2020, 2, 14)} == {"delisted"}
    # a file source's windows corroborate a delisting; no shipped adapter's do
    with Store.open(env["cfg"]) as store:
        assert pipeline.corroborating_codes(published_sources(store)) == files
    with Store.open(env["cfg"]) as store:
        off = pipeline.store_coverage(
            store, index_code="IDX1", as_of=as_of, corroborating_sources=()
        )
    tail = [r for r in off.per_member.to_pylist() if r["instrument_id"] == bbb]
    assert {r["reason"] for r in tail if r["session_date"] > date(2020, 2, 14)} == {"not_fetched"}
    iv = membership_intervals(m.snapshots, m.identifiers, index_code="IDX1", as_of=as_of)
    rp = resolve_prices(m.prices, m.identifiers, as_of=as_of, precedence=())
    cal = sessions("XNYS", date(2020, 1, 2), date(2020, 4, 9))
    covered = fetch_coverage(
        m.fetch_log, m.identifiers, as_of=as_of, sessions=cal, corroborating_sources=files
    )
    exits = delisting_exits(iv, rp, cal, fetch_coverage=covered)
    assert (bbb, date(2020, 2, 14)) in {
        (r["instrument_id"], r["exit_date"]) for r in exits.to_pylist()
    }


def test_store_coverage_leaves_out_a_session_not_closed_at_as_of(env, run):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        for as_of, last in (
            (datetime(2020, 4, 3, 15, 0, tzinfo=UTC), date(2020, 4, 2)),  # Friday, open
            (datetime(2020, 4, 3, 20, 0, tzinfo=UTC), date(2020, 4, 3)),  # at the close
        ):
            result = pipeline.store_coverage(store, index_code="IDX1", as_of=as_of)
            assert max(result.per_session["session_date"].to_pylist()) == last


def test_unusable_cash_degrades_the_load_and_the_build(env, run, capsys):
    from test_api import bar

    from market_data.adapters.base import FetchResult
    from market_data.archive import MemoryArchive

    # the export's split-day dividend loses its per_share_basis
    path = env["export"] / "corporate_actions.csv"
    path.write_text(path.read_text().replace(",new_share", ","))
    assert run(*HISTORY_ARGS) == EXIT_DEGRADED
    assert "reasons=unusable_cash_actions" in capsys.readouterr().out
    # a provider bar with a split and a dividend on one day: the builder counts it
    payload = json.dumps(
        [bar("2025-06-02", 100.0), bar("2025-06-03", 50.0, div=0.5, split=2.0)]
    ).encode()
    memory = MemoryArchive()
    memory.put(
        FetchResult(
            "tiingo", "AAA", "prices", date(2025, 6, 2), date(2025, 6, 3), NOW, "ok",
            payload, "application/json",
        )
    )  # fmt: skip
    result = pipeline.build(
        fake_tiingo(), archive=memory, symbols=None, run_id="b", started_at=NOW, write=False
    )
    assert result.summary.unusable_cash == {"tiingo": {"split_day_cash_without_basis": 1}}
    assert "unusable_cash_actions" in result.reasons and result.outcome == "degraded"


def test_report_precedence_error_never_quotes_a_series(env, run, monkeypatch, capsys):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    assert publish_pending(env["cfg"]).exit_code == 0

    def clash(*a, **kw):
        raise ValueError("2 sources for one instrument and date: ['private_history:t_secret']")

    monkeypatch.setattr(pipeline, "resolve_prices", clash)
    capsys.readouterr()
    assert run("report", "--index", "IDX1") == EXIT_ERROR
    err = capsys.readouterr().err
    assert "pass --precedence" in err and "t_secret" not in err


def test_map_openfigi_without_a_key_says_how_to_get_one(env, run, monkeypatch, capsys):
    from market_data.resolve import openfigi

    monkeypatch.delenv("OPENFIGI_API_KEY", raising=False)
    monkeypatch.setattr(openfigi.OpenFigiClient, "map", lambda self, jobs: [])
    assert run("map", "--no-existing", "--openfigi") in (EXIT_OK, EXIT_DEGRADED)
    assert openfigi.KEY_HELP in capsys.readouterr().err


def test_map_listings_dry_run_prints_counts_only(env, run, monkeypatch, capsys):
    # chantier 4: one OpenFIGI job per instrument with a composite FIGI; counts only on the line
    from market_data.resolve import openfigi

    monkeypatch.delenv("OPENFIGI_API_KEY", raising=False)
    asked: list[dict] = []

    def fake_map(self, jobs):
        asked.extend(jobs)
        return [{"data": [{"ticker": "QQQZ", "exchCode": "ZZ", "compositeFIGI": j["idValue"]}]}
                for j in jobs]  # fmt: skip

    monkeypatch.setattr(openfigi.OpenFigiClient, "map", fake_map)
    assert run(*HISTORY_ARGS, "--write") in (EXIT_OK, EXIT_DEGRADED)
    capsys.readouterr()
    assert run("map", "--no-existing", "--listings") in (EXIT_OK, EXIT_DEGRADED)
    out = capsys.readouterr().out
    assert asked and all(j["idType"] == "ID_BB_GLOBAL" for j in asked)
    assert "listings_jobs=" in out and "listings_mismatched=" in out
    assert "QQQZ" not in out and "private_history:" not in out


# --- declarations (Chantier 2, Spec §5.2 and §5.4) ----------------------------------------------

BROKER = {"source_code": "my_broker", "licence": "my broker's terms, personal use"}


def set_manifest(env, **keys) -> None:
    path = env["export"] / "manifest.json"
    path.write_text(json.dumps({**json.loads(path.read_text()), **keys}))


def pending(landing: Path, table: str) -> list[Path]:
    """The batches of ``table`` waiting in the landing (not yet published)."""
    d = landing / table
    return sorted(p for p in d.iterdir() if p.is_dir()) if d.is_dir() else []


def landed_codes(landing: Path, table: str) -> set[str]:
    return {
        c
        for b in pending(landing, table)
        for c in pq.read_table(b / "data.parquet")["source_code"].to_pylist()
    }


def test_load_history_lands_sources_batch(env, run):
    set_manifest(env, **BROKER)
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    landing = env["store"] / "landing"
    (batch,) = pending(landing, SOURCES.table_name)
    infos = infos_from_table(pq.read_table(batch / "data.parquet"))
    assert infos == {"my_broker": SourceInfo("my_broker", BROKER["licence"], origin="file")}
    assert landed_codes(landing, "prices_v1") == {"my_broker"}
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        assert published_sources(store)["my_broker"].origin == "file"
        assert set(store.read_asof("prices")["source_code"].to_pylist()) == {"my_broker"}
    pieces_ = [(p["step"], p["source"]) for p in pieces(env)]
    assert pieces_ == [("load-history", "my_broker")]


def test_unchanged_declaration_lands_no_new_vintage(env, run):
    set_manifest(env, **BROKER)
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert pending(env["store"] / "landing", SOURCES.table_name) == []
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        assert store.read_asof(SOURCES.table_name).num_rows == 1


def test_changed_licence_lands_new_vintage(env, run):
    set_manifest(env, **BROKER)
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    between = datetime.now(UTC)
    set_manifest(env, licence="my broker's new terms", redistribution="no")
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert len(pending(env["store"] / "landing", SOURCES.table_name)) == 1
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        now = published_sources(store)["my_broker"]
        before = published_sources(store, as_of=between)["my_broker"]
    assert (now.licence, now.redistribution) == ("my broker's new terms", False)
    assert (before.licence, before.redistribution) == (BROKER["licence"], None)


def test_undeclared_code_raises_before_writing(tmp_path):
    declared = pipeline.declarations()
    landing = tmp_path / "landing"
    tables = [
        (INSTRUMENT_IDENTIFIERS, identifiers({"tiingo:AAA": I1})),  # declared: would land
        (INSTRUMENT_IDENTIFIERS, identifiers({"nope:BBB": I1, "zz:CCC": I1})),
    ]
    with pytest.raises(pipeline.UndeclaredSourceError) as info:
        pipeline._write(tables, landing=landing, run_id="r", declared=declared, published={})
    assert isinstance(info.value, ValueError)
    assert info.value.codes == ("nope", "zz")
    assert "nope" in str(info.value)
    assert not landing.exists() or not any(landing.rglob("*"))


def test_write_lands_only_declarations_that_differ_from_published(tmp_path):
    declared = pipeline.declarations()
    landing = tmp_path / "landing"
    ids = identifiers({"tiingo:AAA": I1, "massive:BBB": I1})
    written = pipeline._write(
        [(INSTRUMENT_IDENTIFIERS, ids)],
        landing=landing,
        run_id="r",
        declared=declared,
        published={"tiingo": declared["tiingo"]},
    )
    assert written == {"sources": 1, "instrument_identifiers": 2}
    assert landed_codes(landing, SOURCES.table_name) == {"massive"}


class FakeFigi:
    """``OpenFigiClient.map``: one composite per job (a made-up FIGI per ticker)."""

    def map(self, jobs):
        return [
            {"data": [{"figi": f"BBG000SYN{j['idValue']}", "ticker": j["idValue"],
                       "compositeFIGI": f"BBG000SYN{j['idValue']}", "exchCode": "US"}]}
            for j in jobs
        ]  # fmt: skip


def test_map_step_declares_openfigi_sec_manual(env):
    from market_data.resolve.mapping import (
        MANUAL_SCHEMA,
        OBSERVATION_INPUT_SCHEMA,
        SPAN_SCHEMA,
        link_issuers,
    )

    end = date(2025, 6, 6)
    obs = pa.Table.from_pylist(
        [{"source_code": "tiingo", "source_symbol": "AAA", "id_scheme": "ticker",
          "id_value": "AAA", "valid_date": end, "valid_to": None, "name": None}],
        schema=OBSERVATION_INPUT_SCHEMA,
    )  # fmt: skip
    spans = pa.Table.from_pylist(
        [{"source_code": "tiingo", "source_symbol": s, "first_date": date(2025, 1, 2),
          "last_date": end} for s in ("AAA", "MMM")],
        schema=SPAN_SCHEMA,
    )  # fmt: skip
    manual = pa.Table.from_pylist(
        [{"source_code": "tiingo", "source_symbol": "MMM", "instrument_id": None,
          "composite_figi": "BBG000SYNMAN", "valid_date": date(2025, 1, 2), "valid_to": None,
          "link_reason": None}],
        schema=MANUAL_SCHEMA,
    )  # fmt: skip
    landing = env["store"] / "landing"
    result = pipeline.map_identifiers(
        observations=[obs], spans=[spans], existing=None, run_id="m", started_at=NOW,
        write=True, manual=manual, figi_client=FakeFigi(), landing=landing,
        reports=env["reports"], load_time=NOW, published={},
    )  # fmt: skip
    assert result.outcome != "error", result.summary.error
    ids = landed_codes(landing, "instrument_identifiers_v1")
    assert {"openfigi", "manual"} <= ids
    assert landed_codes(landing, SOURCES.table_name) == ids
    # the issuer link lands its own declaration (``sec``) with its rows
    (batch,) = pending(landing, "instrument_identifiers_v1")
    linked = link_issuers(
        pq.read_table(batch / "data.parquet"),
        pa.table({"cik": ["0000000901"], "ticker": ["AAA"]}),
        load_time=NOW,
        as_of=end,
    )
    other = env["root"] / "landing2"
    pipeline._write(
        [(INSTRUMENT_IDENTIFIERS, linked)], landing=other, run_id="s",
        declared=pipeline.declarations(), published={},
    )  # fmt: skip
    assert "sec" in landed_codes(other, SOURCES.table_name)


def test_declare_from_manifest(env, run, capsys):
    set_manifest(env, **BROKER)
    before = tree(env["root"])
    assert run("declare", "--from-manifest", "{export}") == EXIT_OK
    assert tree(env["root"]) == before
    out = capsys.readouterr().out
    assert "would declare my_broker" in out and "declare: ok (dry run)" in out
    assert run("declare", "--from-manifest", "{export}", "--write") == EXIT_OK
    landing = env["store"] / "landing"
    assert [p.name for p in landing.iterdir()] == [SOURCES.table_name]
    (batch,) = pending(landing, SOURCES.table_name)
    assert set(infos_from_table(pq.read_table(batch / "data.parquet"))) == {"my_broker"}
    assert [(p["step"], p["source"]) for p in pieces(env)] == [("declare", None)]
    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        assert published_sources(store)["my_broker"].licence == BROKER["licence"]
    # declared again, unchanged: nothing lands
    assert run("declare", "--from-manifest", "{export}", "--write") == EXIT_OK
    assert pending(landing, SOURCES.table_name) == []


def test_declare_installed(env, run, capsys):
    assert run("declare", "--installed", "massive", "manual", "--write") == EXIT_OK
    landing = env["store"] / "landing"
    (batch,) = pending(landing, SOURCES.table_name)
    installed = pipeline.declarations()
    assert infos_from_table(pq.read_table(batch / "data.parquet")) == {
        c: installed[c] for c in ("massive", "manual")
    }
    capsys.readouterr()
    assert run("declare", "--installed", "massive", "nope") == EXIT_ERROR
    err = capsys.readouterr().err
    assert "usage:" in err and "nope" in err
    assert len(pending(landing, SOURCES.table_name)) == 1


def test_declare_needs_one_door(env, run):
    with pytest.raises(SystemExit):
        run("declare", "--write")
    with pytest.raises(SystemExit):
        run("declare", "--installed", "massive", "--from-manifest", "{export}")


def test_step_source_of_a_load_is_the_manifest_code(env):
    import argparse

    set_manifest(env, **BROKER)
    ns = argparse.Namespace(dir=env["export"])
    assert cli._step_source("load-history", ns) == "my_broker"
    assert cli._step_source("load-history", argparse.Namespace(dir=env["root"] / "nope")) is None


def test_corroborating_codes_follow_origin():
    from market_data.adapters.massive import MassiveAdapter

    infos = {
        "my_broker": SourceInfo("my_broker", "synthetic", origin="file"),
        "massive": pipeline.declarations()["massive"],
    }
    assert pipeline.corroborating_codes(infos) == {"my_broker"}

    class Corroborates:
        corroborates_delisting = True

    adapters = {"massive": MassiveAdapter, "x": Corroborates}
    assert pipeline.corroborating_codes(infos, adapters) == {"my_broker", "x"}
    assert set(pipeline.shipped_adapter_classes()) == {"massive", "tiingo"}


# --- index-reference ---------------------------------------------------------------------------

# member -> (name, last ticker); every one invented
INDEX_MEMBERS = {
    "AAA UN Equity": ("Alpha Widgets Inc", "AAA"),
    "BBB UN Equity": ("Beta Widgets Corp", "BBB"),
    "CCC UN Equity": ("Gamma Widgets Inc", "CCC"),
    "DDD UN Equity": ("Delta Widgets Holdings Inc", "DDD"),
    "EEE UN Equity": ("Epsilon Widgets plc", "EEE"),
}
# (index, date) -> members: two ruled indices
INDEX_SNAPSHOTS = {
    ("SPX", "2024-01-31"): ("AAA UN Equity", "BBB UN Equity"),
    ("SPX", "2024-02-29"): ("AAA UN Equity", "BBB UN Equity", "CCC UN Equity"),
    ("SPX", "2024-03-28"): ("AAA UN Equity", "CCC UN Equity", "DDD UN Equity"),
    ("NDX", "2024-01-31"): ("AAA UN Equity",),
    ("NDX", "2024-02-29"): ("AAA UN Equity",),
    ("NDX", "2024-03-28"): ("AAA UN Equity", "EEE UN Equity"),
}
# CCC by ticker; BBB dated on the review's Friday (moves to its effective date); DDD by name
# only; ZZZ fits no transition (unconfirmed)
PUBLIC_ROWS = (
    ("SPX", "add", "CCC", "Gamma Widgets Inc", "2024-02-12"),
    ("SPX", "remove", "BBB", "Beta Widgets Corp", "2024-03-15"),
    ("SPX", "add", "", "Delta Widgets Holdings", "2024-03-18"),
    ("NDX", "add", "ZZZ", "Zeta Widgets Inc", "2024-02-05"),
)


def index_export(directory: Path) -> Path:
    import csv

    directory.mkdir(parents=True)
    manifest = json.loads((HISTORY / "manifest.json").read_text())
    (directory / "manifest.json").write_text(json.dumps(manifest))
    with (directory / "securities.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["member_id", "name", "last_ticker"])
        for member, (name, ticker) in INDEX_MEMBERS.items():
            w.writerow([member, name, ticker])
    with (directory / "index_snapshots.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["date", "index", "member_id", "weight"])
        for (index, day), members in INDEX_SNAPSHOTS.items():
            for member in members:
                w.writerow([day, index, member, ""])
    return directory


def public_file(
    path: Path, rows=PUBLIC_ROWS, reason="synthetic", reference="https://example.org/x"
) -> Path:
    import csv

    from market_data.index_changes import PUBLIC_CHANGES_COLUMNS

    with path.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(PUBLIC_CHANGES_COLUMNS)
        for index, change, ticker, name, day in rows:
            w.writerow([index, change, ticker, name, day, reason, reference, "w"])
    return path


@pytest.fixture
def index_args(env):
    export = index_export(env["root"] / "index_export")
    public = public_file(env["root"] / "public_changes.csv")
    return ("index-reference", "--export", str(export), "--public-changes", str(public))


def counts_of(out: str) -> dict[str, str]:
    line = next(x for x in out.splitlines() if x.startswith("index-reference:"))
    return dict(p.split("=", 1) for p in line.split() if "=" in p)


def no_label(text: str) -> None:
    for member, (name, _) in INDEX_MEMBERS.items():
        assert member not in text and name not in text
    for row in PUBLIC_ROWS:
        assert row[3] not in text


def test_index_reference_dry_run_counts(env, run, index_args, capsys):
    before = tree(env["root"])
    assert run(*index_args) == EXIT_OK
    assert tree(env["root"]) == before
    captured = capsys.readouterr()
    assert "index-reference: ok (dry run)" in captured.out
    counts = counts_of(captured.out)
    assert counts["indices"] == "2" and counts["unruled_indices"] == "0"
    assert counts["public_rows"] == "4" and counts["confirmed"] == "3"
    assert counts["public_unconfirmed"] == "1" and counts["changes"] == "3"
    assert int(counts["calendar"]) > 0
    no_label(captured.out + captured.err)


def test_index_reference_write_publishes_two_batches(env, run, index_args, capsys):
    from open_data_store.contracts.standard.market import INDEX_CALENDAR, INDEX_CHANGES

    from market_data.tokens import token

    assert run(*index_args, "--write") == EXIT_OK
    no_label(capsys.readouterr().out)
    landing = env["store"] / "landing"
    (cal_batch,) = pending(landing, INDEX_CALENDAR.table_name)
    (chg_batch,) = pending(landing, INDEX_CHANGES.table_name)
    calendar = pq.read_table(cal_batch / "data.parquet")
    changes = pq.read_table(chg_batch / "data.parquet")
    assert set(calendar["source_code"].to_pylist()) == {"index_rules"}
    assert set(calendar["index_code"].to_pylist()) == {"SPX", "NDX"}  # the export's, not SXXP
    assert min(calendar["valid_date"].to_pylist()).year == 2024
    assert set(changes["source_code"].to_pylist()) == {"index_public"}
    assert set(changes["snapshot_source_code"].to_pylist()) == {"private_history"}
    rows = sorted((r["change"], r["source_symbol"], r["valid_date"]) for r in changes.to_pylist())
    tok = {m: token("private_history", m, SALT.encode()) for m in INDEX_MEMBERS}
    assert rows == sorted(
        [
            ("add", tok["CCC UN Equity"], date(2024, 2, 12)),
            ("remove", tok["BBB UN Equity"], date(2024, 3, 18)),
            ("add", tok["DDD UN Equity"], date(2024, 3, 18)),
        ]
    )
    (src_batch,) = pending(landing, SOURCES.table_name)
    infos = infos_from_table(pq.read_table(src_batch / "data.parquet"))
    assert set(infos) == {"index_rules", "index_public"}
    assert {i.origin for i in infos.values()} == {"operator"}
    (run_dir,) = (env["reports"] / "runs").iterdir()
    counts = pq.read_table(run_dir / pipeline.INDEX_COUNTS_FILE)
    assert set(counts["index_code"].to_pylist()) == {"SPX", "NDX"}
    assert sum(counts["confirmed"].to_pylist()) == 3

    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        m = load_market_inputs(store, as_of=datetime.now(UTC))
        declared = published_sources(store)
    assert m.calendar.num_rows == calendar.num_rows
    assert m.changes.num_rows == 3
    assert declared["index_public"].attribution.startswith("Wikipedia contributors")


def test_rerun_is_idempotent(env, run, index_args, capsys):
    from open_data_store.contracts.standard.market import INDEX_CALENDAR, INDEX_CHANGES

    assert run(*index_args, "--write") == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    capsys.readouterr()
    assert run(*index_args, "--write") == EXIT_OK
    counts = counts_of(capsys.readouterr().out)
    assert counts["calendar"] == "0" and counts["changes"] == "0"
    landing = env["store"] / "landing"
    for name in (INDEX_CALENDAR.table_name, INDEX_CHANGES.table_name, SOURCES.table_name):
        assert pending(landing, name) == []


def test_change_dropped_from_the_public_set_is_retired(env, run, index_args, capsys):
    from open_data_store.contracts.standard.market import INDEX_CALENDAR, INDEX_CHANGES
    from open_data_store.market.asof import latest

    from market_data.tokens import token

    assert run(*index_args, "--write") == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    # run 2 omits the CCC add: the complete public set no longer confirms it
    public_file(Path(index_args[-1]), rows=PUBLIC_ROWS[1:])
    capsys.readouterr()
    assert run(*index_args, "--write") == EXIT_OK
    counts = counts_of(capsys.readouterr().out)
    assert counts["calendar"] == "0" and counts["changes"] == "1"
    landing = env["store"] / "landing"
    assert pending(landing, INDEX_CALENDAR.table_name) == []
    (batch,) = pending(landing, INDEX_CHANGES.table_name)
    (row,) = pq.read_table(batch / "data.parquet").to_pylist()
    ccc = token("private_history", "CCC UN Equity", SALT.encode())
    assert (row["source_symbol"], row["change"], row["is_active"]) == (ccc, "add", False)
    assert row["valid_date"] == date(2024, 2, 12)

    assert publish_pending(env["cfg"]).exit_code == 0
    with Store.open(env["cfg"]) as store:
        m = load_market_inputs(store, as_of=datetime.now(UTC))
    current = latest(m.changes, INDEX_CHANGES.natural_key).to_pylist()
    active = {r["source_symbol"] for r in current if r["is_active"]}
    assert len(current) == 3 and len(active) == 2 and ccc not in active


def test_shorter_horizon_rerun_retires_nothing(env, run, index_args, capsys):
    from open_data_store.contracts.standard.market import INDEX_CALENDAR

    assert run(*index_args, "--write") == EXIT_OK  # horizon 2: projections up to load year + 2
    assert publish_pending(env["cfg"]).exit_code == 0
    capsys.readouterr()
    assert run(*index_args, "--horizon-years", "0", "--write") == EXIT_OK
    assert counts_of(capsys.readouterr().out)["calendar"] == "0"
    assert pending(env["store"] / "landing", INDEX_CALENDAR.table_name) == []


def test_index_reference_refuses_missing_paths(env, run, index_args, capsys):
    argv = list(index_args)
    argv[argv.index("--public-changes") + 1] = str(env["root"] / "nope.csv")
    assert run(*argv) == EXIT_ERROR
    assert "usage:" in capsys.readouterr().err
    assert run(*index_args, "--horizon-years", "-1") == EXIT_ERROR
    assert not (env["reports"] / "runs").exists()


def test_index_changes_publish_no_reason_or_reference(env, run, index_args):
    from open_data_store.contracts.standard.market import INDEX_CHANGES

    label = "Alpha Widgets Inc"
    public_file(
        Path(index_args[-1]),
        reason=f"{label} acquired",
        reference="https://example.org/Alpha Widgets Inc",
    )
    assert run(*index_args, "--write") == EXIT_OK
    (batch,) = pending(env["store"] / "landing", INDEX_CHANGES.table_name)
    for path in batch.iterdir():
        assert label.encode() not in path.read_bytes()
    landed = pq.read_table(batch / "data.parquet")
    assert label not in json.dumps(landed.to_pylist(), default=str)
    assert set(landed["reason"].to_pylist()) == {None}
    assert set(landed["reference"].to_pylist()) == {None}
    (run_dir,) = (env["reports"] / "runs").iterdir()
    private = pq.read_table(run_dir / pipeline.INDEX_CONFIRMED_FILE).to_pylist()
    assert len(private) == 3
    assert {r["reason"] for r in private} == {f"{label} acquired"}
    assert {"member_id", "change", "effective_date", "reference", "evidence_source"} <= set(
        private[0]
    )


def test_index_reference_dry_run_keeps_no_confirmed_file(env, run, index_args):
    assert run(*index_args) == EXIT_OK
    assert not (env["reports"] / "runs").exists()


def test_changed_input_writes_only_the_differences(env, run, index_args, capsys):
    from open_data_store.contracts.standard.market import INDEX_CALENDAR, INDEX_CHANGES

    from market_data.tokens import token

    assert run(*index_args, "--write") == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    added = ("NDX", "add", "EEE", "Epsilon Widgets plc", "2024-03-18")
    public_file(Path(index_args[-1]), rows=(*PUBLIC_ROWS, added))
    capsys.readouterr()
    assert run(*index_args, "--write") == EXIT_OK
    counts = counts_of(capsys.readouterr().out)
    assert counts["calendar"] == "0" and counts["changes"] == "1"
    landing = env["store"] / "landing"
    assert pending(landing, INDEX_CALENDAR.table_name) == []
    (batch,) = pending(landing, INDEX_CHANGES.table_name)
    (row,) = pq.read_table(batch / "data.parquet").to_pylist()
    assert row["source_symbol"] == token("private_history", "EEE UN Equity", SALT.encode())
    assert (row["index_code"], row["change"], row["valid_date"]) == (
        "NDX",
        "add",
        date(2024, 3, 18),
    )


def test_calendar_starts_at_the_first_year_of_ruled_indices(env, run, index_args):
    from open_data_store.contracts.standard.market import INDEX_CALENDAR

    snapshots = Path(index_args[2]) / "index_snapshots.csv"
    with snapshots.open("a") as fh:
        fh.write("2019-12-31,IDX9,AAA UN Equity,\n")  # an unruled index, years earlier
    assert run(*index_args, "--write") == EXIT_OK
    (batch,) = pending(env["store"] / "landing", INDEX_CALENDAR.table_name)
    calendar = pq.read_table(batch / "data.parquet")
    assert min(calendar["valid_date"].to_pylist()).year == 2024
    assert set(calendar["index_code"].to_pylist()) == {"SPX", "NDX"}


# --- producers fail closed on undeclared codes (final review, Ruling 18) -----------------------


class SpyFigi:
    """``OpenFigiClient.map`` recording every job (none must be sent for an undeclared code)."""

    def __init__(self) -> None:
        self.jobs: list = []

    def map(self, jobs):
        self.jobs.extend(jobs)
        return [None] * len(jobs)

    def close(self) -> None:
        pass


def _spans(*series: tuple[str, str]) -> pa.Table:
    from market_data.resolve.mapping import SPAN_SCHEMA

    return pa.Table.from_pylist(
        [{"source_code": c, "source_symbol": s, "first_date": date(2025, 1, 2),
          "last_date": date(2025, 6, 6)} for c, s in series],
        schema=SPAN_SCHEMA,
    )  # fmt: skip


def test_openfigi_series_never_asks_for_an_undeclared_code():
    spans = _spans(("tiingo", "AAA"), ("my_broker", "t_x"), ("nobody", "ZZZ"))
    installed = pipeline.declarations()
    assert pipeline.openfigi_series(None, spans, sources=installed) == [("tiingo", "AAA")]
    unknown = {**installed, "my_broker": None}  # describe_sources' None: nobody declares it
    assert pipeline.openfigi_series(None, spans, sources=unknown) == [("tiingo", "AAA")]
    assert pipeline.openfigi_series(None, spans) == [("tiingo", "AAA")]  # installed only


@pytest.mark.parametrize("write", [False, True])
def test_map_refuses_undeclared_codes_up_front(env, write):
    """A file code's identifiers already published, its spans saved, no declaration anywhere:
    ``UndeclaredSourceError`` before any OpenFIGI job (dry run included) and nothing landed."""
    existing = identifiers({"my_broker:t_x": I1, "tiingo:AAA": I1})
    spy = SpyFigi()
    landing = env["store"] / "landing"
    with pytest.raises(pipeline.UndeclaredSourceError) as info:
        pipeline.map_identifiers(
            observations=[], spans=[_spans(("my_broker", "t_x"), ("tiingo", "AAA"))],
            existing=existing, run_id="m", started_at=NOW, write=write, figi_client=spy,
            landing=landing, reports=env["reports"], load_time=NOW, published={},
        )  # fmt: skip
    assert info.value.codes == ("my_broker",)
    assert "t_x" not in str(info.value)
    assert spy.jobs == []
    assert pending(landing, "instrument_identifiers_v1") == []
    # existing rows alone carry the code: the same refusal
    with pytest.raises(pipeline.UndeclaredSourceError):
        pipeline.map_identifiers(
            observations=[], spans=[], existing=existing, run_id="m", started_at=NOW,
            write=write, landing=landing, reports=env["reports"], load_time=NOW,
        )  # fmt: skip
    # declared (published, or a saved history load's declaration): it runs
    mine = SourceInfo("my_broker", "synthetic", origin="file")
    for kw in ({"published": {"my_broker": mine}}, {"extra": [mine]}):
        result = pipeline.map_identifiers(
            observations=[], spans=[_spans(("my_broker", "t_x"))], existing=existing,
            run_id="m", started_at=NOW, write=False, figi_client=spy, load_time=NOW, **kw,
        )  # fmt: skip
        assert result.outcome != "error"
    assert spy.jobs == []  # a file code is never sent either


def strip_declarations(env) -> None:
    """Publish the landed batches as a store from before declarations: the ``sources`` batches
    dropped, the declared-source check off, and the history loads' saved declarations gone."""
    import dataclasses

    landing = env["store"] / "landing"
    for batch in pending(landing, SOURCES.table_name):
        shutil.rmtree(batch)
    for saved in (env["reports"] / "runs").glob(f"*/{pipeline.DECLARATION_FILE}"):
        saved.unlink()
    contracts = {
        (c.name, c.major): dataclasses.replace(c, requires_declared_source=False)
        for c in MARKET_CONTRACTS
    }
    contracts[(SOURCES.name, SOURCES.major)] = SOURCES
    assert publish_pending(env["cfg"], contracts=contracts).exit_code == 0


def test_store_coverage_refuses_undeclared_codes(env, run):
    assert run(*HISTORY_ARGS, "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    strip_declarations(env)
    as_of = datetime.now(UTC)
    with Store.open(env["cfg"]) as store:
        with pytest.raises(pipeline.UndeclaredSourceError) as info:
            pipeline.store_coverage(store, index_code="IDX1", as_of=as_of)
        assert info.value.codes == ("private_history",)  # the fixture export's code
        # explicit corroborating codes: the caller's choice, no declaration read
        pipeline.store_coverage(store, index_code="IDX1", as_of=as_of, corroborating_sources=())


def test_declare_dry_run_reads_the_store(env, run, capsys):
    set_manifest(env, **BROKER)
    assert run("declare", "--installed", "massive", "--write") == EXIT_OK
    assert run("declare", "--from-manifest", "{export}", "--write") == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    capsys.readouterr()
    assert run("declare", "--installed", "massive", "tiingo") == EXIT_OK
    out = capsys.readouterr().out
    assert "already published massive" in out and "would declare tiingo" in out
    assert "would declare massive" not in out and "sources=1" in out
    set_manifest(env, licence="my broker's new terms")
    assert run("declare", "--from-manifest", "{export}") == EXIT_OK
    assert "would declare my_broker" in capsys.readouterr().out
    assert pending(env["store"] / "landing", SOURCES.table_name) == []


def test_declare_refuses_two_declarations_of_one_code(tmp_path):
    a = SourceInfo("my_broker", "terms a", origin="file")
    b = SourceInfo("my_broker", "terms b", origin="file")
    kw = dict(run_id="d", started_at=NOW, write=True, landing=tmp_path / "landing")
    with pytest.raises(ValueError, match="my_broker"):
        pipeline.declare([a, b], **kw)
    assert not (tmp_path / "landing").exists()
    assert pipeline.declare([a, a], **kw).counts == {"sources": 1}


# --- compositions -------------------------------------------------------------------------------


@pytest.fixture
def wiki(env, monkeypatch) -> Wikipedia:
    """A fake Wikipedia behind the command: two small indices, one entry two weeks ago. The
    corrections of the package are about the real ones: only the operator's file counts. ``ago``
    counts from the day of the test, not of the import: a run may pass midnight in between."""
    monkeypatch.setitem(globals(), "TODAY", datetime.now(UTC).date())
    shipped = load_corrections()
    monkeypatch.setattr(
        cli,
        "load_corrections",
        lambda extra: tuple(c for c in load_corrections(extra) if c not in shipped),
    )
    for code in INDEX_PAGES:
        monkeypatch.setitem(INDEX_PAGES, code, replace(INDEX_PAGES[code], low=1, high=20))
    fake, entry = Wikipedia(), ago(14)
    for rule in INDEX_PAGES.values():
        fake.pages[rule.members_title] = members_html("AAA BBB", cik=rule.has_cik)
        fake.pages[rule.changes_title] = changes_html([Change(entry, "add", "BBB")])
    monkeypatch.setattr(
        cli, "make_wikipedia", lambda archive: fake.client(archive, lambda: datetime.now(UTC))
    )
    for var in ("SINCE", "LAG_SESSIONS", "REFRESH_DAYS", "CORRECTIONS"):
        monkeypatch.delenv(f"MOF_COMPOSITIONS_{var}", raising=False)
    monkeypatch.setenv("MOF_COMPOSITIONS_SINCE", ago(60).isoformat())
    return fake


TODAY = datetime.now(UTC).date()


def ago(days: int) -> date:
    return TODAY - timedelta(days=days)


def published(env) -> dict:
    with Store.open(env["cfg"]) as store:
        rows = store.read_asof("index_snapshots", datetime.now(UTC)).to_pylist()
    out: dict = {}
    for r in rows:
        out.setdefault((r["index_code"], r["valid_date"]), set()).add(r["source_symbol"])
    return out


def test_compositions_dry_run_names_the_pages_it_would_ask(env, run, wiki, capsys):
    before = tree(env["root"])
    assert run("compositions") == EXIT_OK
    out = capsys.readouterr().out
    assert out.count("would ask") == 4 and "List of NASDAQ-100 companies" in out
    assert "nothing to compute on" in out
    assert tree(env["root"]) == before and wiki.requests == []


def test_compositions_written_published_and_run_again(env, run, wiki, capsys):
    assert run("compositions", "--write") == EXIT_OK
    line = capsys.readouterr().out.strip()
    assert line.startswith("compositions: ok source=wikipedia requests=4 ")
    assert "SPX=good NDX=good" in line and "AAA" not in line and "BBB" not in line
    assert len(wiki.requests) == 4
    # nothing is worked out twice while its rows wait
    assert run("compositions", "--write") == EXIT_ERROR
    assert "is waiting in the landing" in capsys.readouterr().err and len(wiki.requests) == 4
    assert publish_pending(env["cfg"]).exit_code == 0
    held = published(env)
    assert held["SPX", ago(60)] == {"AAA"} and {"AAA", "BBB"} in held.values()
    assert run("compositions", "--write") == EXIT_OK
    assert " snapshots=0 changes=0 links=0 " in capsys.readouterr().out
    assert not list((env["store"] / "landing").glob("*_v1/*"))
    # a dry run then computes on the archived pages
    before = tree(env["root"])
    assert run("compositions") == EXIT_OK
    out = capsys.readouterr().out
    assert out.count("(archived: revision ") == 4 and "compositions: ok (dry run)" in out
    assert tree(env["root"]) == before and len(wiki.requests) == 8
    record = json.loads(max(env["reports"].glob("runs/*-compositions/summary.json")).read_text())
    assert record["parameters"] == {"SPX": "good", "NDX": "good"}
    assert run("report", "--allow-degraded") == EXIT_OK  # the piece is one the report can read


def test_compositions_exit_codes(env, run, wiki, capsys):
    assert run("compositions", "--write", "--index", "NDX") == EXIT_OK
    assert len(wiki.requests) == 2
    assert publish_pending(env["cfg"]).exit_code == 0
    rule = INDEX_PAGES["NDX"]
    wiki.refuse = {rule.members_title: 404}
    assert run("compositions", "--write", "--index", "NDX") == EXIT_DEGRADED
    said = capsys.readouterr()
    assert "NDX=unavailable reasons=wikipedia_unavailable" in said.out
    assert f"NDX: Wikipedia page '{rule.members_title}': HTTP 404" in said.err
    assert run("compositions", "--write", "--index", "NDX", "--allow-degraded") == EXIT_OK
    assert run("compositions", "--write", "--index", "NDX", "--from-archive") == EXIT_OK
    assert len(wiki.requests) == 4 + 2
    wiki.refuse = {}
    wiki.pages[rule.members_title] = members_html("AAA BBB CCC", cik=False)
    assert run("compositions", "--write", "--index", "NDX") == EXIT_DEGRADED
    assert "NDX=conflict reasons=composition_conflict" in capsys.readouterr().out
    assert not list((env["store"] / "landing").glob("*_v1/*"))
    assert run("compositions", "--index", "NDX") == EXIT_DEGRADED  # a dry run says it too


def test_compositions_refused_before_any_request(env, run, wiki, monkeypatch, capsys, tmp_path):
    def refused(*argv: str) -> str:
        assert run("compositions", *argv) == EXIT_ERROR
        return capsys.readouterr().err

    with monkeypatch.context() as patch:
        patch.setattr(cli, "make_wikipedia", make_wikipedia)
        patch.delenv("MOF_WIKIPEDIA_USER_AGENT", raising=False)
        assert "MOF_WIKIPEDIA_USER_AGENT is not set" in refused("--write")
    with monkeypatch.context() as patch:
        patch.delenv("OPEN_DATA_STORE_CATALOG")
        assert "--write needs the store" in refused("--write")
    with monkeypatch.context() as patch:
        patch.setenv("MOF_COMPOSITIONS_SINCE", "last year")
        said = refused("--write")
        assert "MOF_COMPOSITIONS_SINCE: must be a date" in said and "last year" not in said
    fixes = tmp_path / "fixes.csv"
    monkeypatch.setenv("MOF_COMPOSITIONS_CORRECTIONS", str(fixes))
    assert "MOF_COMPOSITIONS_CORRECTIONS: not read (FileNotFoundError)" in refused("--write")
    fixes.write_text("index_code,effective,action,symbol,new_symbol,reference\nSPX,x,add,A,,y\n")
    assert "bad effective" in refused("--write")
    assert wiki.requests == [] and not (env["store"] / "landing").exists()
    assert not env["archive"].exists()


def test_compositions_refused_by_a_store_that_would_not_take_them(env, run, wiki, capsys):
    con = connect(env["cfg"], read_only=False)
    con.execute("DELETE FROM lake.ref.contracts WHERE name = 'index_changes'")
    con.close()
    assert run("compositions", "--write") == EXIT_ERROR
    assert "the store has not approved index_changes_v1" in capsys.readouterr().err
    assert wiki.requests == [] and not (env["store"] / "landing").exists()
    assert run("compositions") == EXIT_OK  # a dry run lands nothing


def test_compositions_dry_run_over_a_damaged_archive(env, run, wiki, capsys):
    assert run("compositions", "--write", "--index", "NDX") == EXIT_OK
    for path in (env["archive"] / "wikipedia").rglob("*.bin"):
        path.write_bytes(path.read_bytes()[:-10])
    assert run("compositions", "--index", "NDX") == EXIT_OK
    assert capsys.readouterr().out.count("(archived: none)") == 2


def test_compositions_first_date_and_correction(env, run, wiki, monkeypatch, tmp_path):
    fixes = tmp_path / "fixes.csv"
    fixes.write_text(
        "index_code,effective,action,symbol,new_symbol,reference\n"
        f"SPX,{ago(30)},remove,LEFT,,https://example.com/notice\n"
    )
    monkeypatch.setenv("MOF_COMPOSITIONS_CORRECTIONS", str(fixes))
    assert run("compositions", "--write", "--since", str(ago(45))) == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    held = published(env)
    assert min(day for _, day in held) == ago(45)
    assert held["SPX", ago(45)] == {"AAA", "LEFT"} and held["NDX", ago(45)] == {"AAA"}


def test_compositions_name_what_completes_a_history(env, run, wiki, capsys):
    assert run("compositions", "--write", "--since", str(ago(45))) == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    assert "cut_short" not in capsys.readouterr().out
    assert run("compositions", "--write") == EXIT_OK
    said = capsys.readouterr()
    assert " history_cut_short=SPX,NDX(--rebuild) " in said.out
    assert f"SPX: the history in the store begins on {ago(45)}, after {ago(60)}" in said.err
    assert f"compositions --rebuild --write --since {ago(60)} completes it" in said.err
    assert run("compositions", "--rebuild", "--write", "--since", str(ago(60))) == EXIT_OK
    assert publish_pending(env["cfg"]).exit_code == 0
    assert run("compositions", "--write") == EXIT_OK
    said = capsys.readouterr()
    assert "cut_short" not in said.out and "begins on" not in said.err
    assert min(day for _, day in published(env)) == ago(60)


def test_compositions_compared_with_a_file_source(env, run, wiki, monkeypatch, capsys):
    """Wikipedia's rows since two months ago, a file source that goes back more than a year: the
    default first date does not follow ``MOF_COMPOSITIONS_SINCE``, set after the export."""
    assert run("compositions", "--compare") == EXIT_DEGRADED
    assert "reasons=wikipedia_unavailable,nothing_compared" in capsys.readouterr().out
    assert run("compositions", "--write") == EXIT_OK
    filed(env, "SPX", {ago(400): "aaa", ago(20): "aaa", ago(9): "aaa bbb", ago(6): "aaa left"})
    assert publish_pending(env["cfg"]).exit_code == 0
    capsys.readouterr()
    before, requests = tree(env["root"]), len(wiki.requests)
    assert run("compositions", "--compare", "--index", "SPX") == EXIT_OK
    out = capsys.readouterr().out
    assert "compared=4 not_compared=0 identical=3 median=0 most=2 SPX=good" in out
    assert f"SPX {ago(6).year}: " in out and "differing members: median " in out
    assert "LEFT" not in out and "bbb" not in out
    assert tree(env["root"]) == before and len(wiki.requests) == requests
    # kept with --write: the counts on the record, the names in the private file; nothing landed
    assert run("compositions", "--compare", "--write") == EXIT_OK
    capsys.readouterr()
    newest = max(env["reports"].glob("runs/*-compositions/summary.json"))
    record = json.loads(newest.read_text())
    assert (record["kind"], set(record["by_year"])) == ("compare", {"SPX", "NDX"})
    names = json.loads((newest.parent / pipeline.COMPARISON_FILE).read_text())["indices"]["SPX"]
    assert [(d["date"], d["only_file"], d["only_wikipedia"]) for d in names["differences"]] == [
        (str(ago(6)), [["left"]], ["BBB"])
    ]
    assert not list((env["store"] / "landing").glob("*_v1/*"))
    # the piece of the last real run is still the one the report reads
    assert {p["kind"] for p in pipeline._pieces(env["reports"])} == {None, "compare"}
    # after the last composition filed, and before the last session whatever weekend or holiday
    assert run("compositions", "--compare", "--since", str(ago(5))) == EXIT_DEGRADED
    assert "reasons=nothing_compared" in capsys.readouterr().out
    # refused: no session opened on or after the first date, whatever today is
    assert run("compositions", "--compare", "--since", str(ago(-1))) == EXIT_ERROR
    assert "is after the last session opened" in capsys.readouterr().err
    assert run("compositions", "--compare", "--rebuild") == EXIT_ERROR
    assert "--rebuild has no use with it" in capsys.readouterr().err
    monkeypatch.delenv("MOF_MARKET_REPORTS")
    assert run("compositions", "--compare", "--write") == EXIT_ERROR
    monkeypatch.delenv("OPEN_DATA_STORE_CATALOG")
    assert run("compositions", "--compare") == EXIT_ERROR
    assert "--compare needs the store" in capsys.readouterr().err


def filed(env, code: str, compositions: dict[date, str]) -> None:
    """Lands the compositions of a file source, its instruments named by their tokens, and those of
    the daily source: AAA and BBB."""
    at = datetime.now(UTC) - timedelta(minutes=5)
    stamp = {"known_at": at, "known_at_kind": "collected", "known_at_basis": "load_time"}
    stamp |= {"source_doc_id": None}
    members = [
        {"source_code": "my_broker", "index_code": code, "source_symbol": token, "is_member": True,
         "weight": None, "snapshot_size": len(tokens.split()), "valid_date": day} | stamp
        for day, tokens in compositions.items() for token in tokens.split()
    ]  # fmt: skip
    links = [
        {"source_code": source, "instrument_id": who, "id_scheme": "source_symbol",
         "id_value": f"{source}:{symbol}", "valid_date": date(2015, 1, 2), "valid_to": None,
         "link_reason": None} | stamp
        for source, symbol, who in (("my_broker", "aaa", "aaa"), ("my_broker", "bbb", "bbb"),
                                    ("my_broker", "left", "left"), ("massive", "AAA", "aaa"),
                                    ("massive", "BBB", "bbb"))
    ]  # fmt: skip
    broker = SourceInfo(code="my_broker", licence="synthetic broker terms", origin="file")
    infos = [broker, discover_sources()["massive"]]
    for contract, table in (
        (SOURCES, sources_table(infos, known_at=at)),
        (SNAPSHOTS, pa.Table.from_pylist(members, schema=SNAPSHOTS.schema)),
        (INSTRUMENT_IDENTIFIERS, pa.Table.from_pylist(links, schema=INSTRUMENT_IDENTIFIERS.schema)),
    ):
        write_batch(
            contract, table, landing_root=env["cfg"].landing, run_id="filed", producer="test"
        )
