"""End to end through the CLI on synthetic data: a history load, then a Massive night (a fake
transport), the publisher between the steps, the store coverage; the same pass again writes no
new row; a restated second load moves no window. The export declares itself (``source_code``
``my_broker``): its declaration lands with its rows. Every name, FIGI and price here is made up.

Dates are relative to today: Massive's free plan only serves recent sessions."""

from __future__ import annotations

import csv
import json
import math
import os
import re
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from open_data_store.config import StoreConfig
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS, MARKET_CONTRACTS
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.market.asof import latest, sessions
from open_data_store.market.coverage import delisting_exits
from open_data_store.market.membership import membership_intervals
from open_data_store.market.returns import resolve_prices
from open_data_store.market.store import load_market_inputs
from open_data_store.publisher import approve_contract, publish_pending
from open_data_store.reader import Store
from open_data_store.sources import describe_sources, published_sources

from market_data import cli, pipeline
from market_data.adapters._quota import STATE_DIR_ENV
from market_data.adapters.massive import MassiveAdapter
from market_data.cli import EXIT_DEGRADED, EXIT_ERROR, EXIT_OK, main
from market_data.quality import fetch_coverage

SALT = "synthetic-e2e-salt-0123456789"
KEY = "synthetic-massive-key-e2e"
HISTORY = "my_broker"  # the export's own code: nothing special about it
# ticker -> (composite FIGI, CIK); BBB dies inside the history
FIGI = {
    "AAA": ("BBG000SYNE01", "0000000901"),
    "BBB": ("BBG000SYNE02", "0000000902"),
    "CCC": ("BBG000SYNE03", "0000000903"),
}
BASE = {"AAA": 50.0, "BBB": 8.0, "CCC": 120.0}


def close(symbol: str, day: date) -> float:
    n = day.toordinal()
    return round(BASE[symbol] * (1.0 + 0.03 * math.sin((n + len(symbol)) / 5.0)), 2)


class Calendar:
    """The sessions of the run, relative to today (every one closed days ago)."""

    def __init__(self) -> None:
        today = datetime.now(UTC).date()
        days = sessions("XNYS", today - timedelta(days=120), today - timedelta(days=4))
        self.days: list[date] = days["session_date"].to_pylist()
        self.history = self.days[:60]  # the export
        self.massive = self.days[50:]  # the provider, overlapping the history's last ten
        self.bbb_last = self.history[25]  # BBB's last price
        # month-ends as filed (the last session of each month of the history)
        self.snapshots = [
            d
            for d, nxt in zip(self.history, self.history[1:], strict=False)
            if nxt.month != d.month
        ]
        self.export = datetime.combine(self.history[-1], datetime.min.time(), UTC) + timedelta(
            days=1, hours=2
        )


def write_export(directory, cal: Calendar) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    manifest = {
        "export_time": cal.export.isoformat(),
        "adjustment": "none",
        "dates_timezone": "exchange",
        "dividends": "gross",
        "source_description": "synthetic end-to-end export",
        "source_code": HISTORY,
        "licence": "synthetic broker terms (fake data)",
    }
    (directory / "manifest.json").write_text(json.dumps(manifest))
    members = {f"{t} UN Equity": t for t in FIGI}
    with (directory / "securities.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["member_id", "name", "composite_figi", "exchange_code", "last_ticker"])
        for member, t in members.items():
            w.writerow([member, f"{t} Synthetic Corp", FIGI[t][0], "UN", t])
    with (directory / "prices_daily.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["member_id", "date", "close", "volume", "currency"])
        for member, t in members.items():
            for d in cal.history:
                if t == "BBB" and d > cal.bbb_last:
                    break
                w.writerow([member, d.isoformat(), close(t, d), 1000, "USD"])
    with (directory / "index_snapshots.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["date", "index", "member_id", "weight"])
        dead_after = next(d for d in cal.snapshots if d >= cal.bbb_last)
        for d in cal.snapshots:
            for member, t in members.items():
                if t != "BBB" or d <= dead_after:  # BBB is still filed after its last price
                    w.writerow([d.isoformat(), "IDX1", member, ""])
    with (directory / "corporate_actions.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["member_id", "source_action_type", "ex_date", "amount", "currency"])
        w.writerow(["AAA UN Equity", "Regular Cash", cal.history[30].isoformat(), 0.2, "USD"])


def massive_handler(cal: Calendar):
    def tickers(active: bool) -> list[dict]:
        if active:
            return [
                {"ticker": t, "market": "stocks", "active": True, "composite_figi": FIGI[t][0],
                 "cik": FIGI[t][1]}
                for t in ("AAA", "CCC")
            ]  # fmt: skip
        dead = (cal.bbb_last + timedelta(days=1)).isoformat() + "T00:00:00Z"
        return [
            {"ticker": "BBB", "market": "stocks", "active": False,
             "composite_figi": FIGI["BBB"][0], "delisted_utc": dead},
            {"ticker": "OLDX", "market": "stocks", "active": False,
             "composite_figi": "BBG000SYNE99", "delisted_utc": "2015-03-02T00:00:00Z"},
        ]  # fmt: skip

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == f"Bearer {KEY}"
        path = request.url.path
        if "/aggs/grouped/" in path:
            day = date.fromisoformat(path.rsplit("/", 1)[1])
            stamp = int(datetime(day.year, day.month, day.day, 21, tzinfo=UTC).timestamp() * 1000)
            rows = [
                {"T": t, "o": close(t, day), "h": close(t, day), "l": close(t, day),
                 "c": close(t, day), "v": 2000, "t": stamp}
                for t in ("AAA", "CCC")
            ]  # fmt: skip
            body = {"status": "OK", "adjusted": False, "resultsCount": 2, "results": rows}
            return httpx.Response(200, json=body)
        if path.endswith("/reference/tickers"):
            active = request.url.params["active"] == "true"
            return httpx.Response(200, json={"status": "OK", "results": tickers(active)})
        if path.endswith(("/dividends", "/splits")):
            return httpx.Response(200, json={"status": "OK", "results": []})
        return httpx.Response(404, json={"status": "NOT_FOUND"})

    return handler


@pytest.fixture
def world(tmp_path, monkeypatch):
    cal = Calendar()
    paths = {k: tmp_path / k for k in ("archive", "reports", "store", "export")}
    cfg = StoreConfig(data_root=paths["store"], catalog=str(tmp_path / "meta.ducklake"))
    for c in (*MARKET_CONTRACTS, SOURCES):
        approve_contract(cfg, c, "test")
    for name, value in (
        ("MOF_MARKET_ARCHIVE", paths["archive"]),
        ("MOF_MARKET_REPORTS", paths["reports"]),
        ("OPEN_DATA_STORE_DATA_ROOT", paths["store"]),
        ("OPEN_DATA_STORE_CATALOG", cfg.catalog),
        ("MOF_MARKET_TOKEN_SALT", SALT),
        ("MOF_MARKET_ADAPTERS", "massive"),
        (STATE_DIR_ENV, "off"),
    ):
        monkeypatch.setenv(name, str(value))
    for var in ("MOF_MARKET_MANUAL_MAPPING", "TIINGO_API_KEY", "MASSIVE_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    tick = iter(range(10**9))
    monkeypatch.setattr(
        cli,
        "make_adapter",
        lambda source: MassiveAdapter(
            KEY,
            transport=httpx.MockTransport(massive_handler(cal)),
            sleep=lambda s: None,
            clock=lambda: next(tick) * 100.0,
        ),
    )
    write_export(paths["export"], cal)
    return cal, paths, cfg


def publish(cfg) -> int:
    """Publish the landed batches; the number of new rows they wrote."""
    result = publish_pending(cfg)
    assert result.exit_code == 0 and not result.quarantined
    return sum(p["rows"] for p in result.published)


def run(*argv: str) -> int:
    return main(list(argv))


def nightly(cal: Calendar) -> None:
    for kind, extra in (
        ("symbols", ()),
        ("prices", ("--from", cal.massive[0].isoformat(), "--to", cal.massive[-1].isoformat())),
        ("actions", ("--from", cal.massive[0].isoformat(), "--to", cal.massive[-1].isoformat())),
    ):
        assert run("fetch", "--write", "--source", "massive", "--kind", kind, *extra) == EXIT_OK


def map_build_publish(cfg) -> int:
    """map, publish (build reads the published mapping), build, publish: the new rows."""
    assert run("map", "--write") in (EXIT_OK, EXIT_DEGRADED)
    rows = publish(cfg)
    assert run("build", "--write", "--source", "massive") in (EXIT_OK, EXIT_DEGRADED)
    return rows + publish(cfg)


def report(reports) -> dict:
    """``report --index`` across the junction; the report it wrote."""
    code = run(
        "report", "--write", "--index", "IDX1", "--precedence", HISTORY, "massive",
        "--snapshot-precedence", HISTORY,
    )  # fmt: skip
    assert code in (EXIT_OK, EXIT_DEGRADED)
    return json.loads(sorted(reports.glob("*-report-report.json"))[-1].read_text())


def open_windows(cfg) -> list[tuple]:
    with Store.open(cfg) as store:
        ids = store.read_asof("instrument_identifiers")
    rows = latest(ids, INSTRUMENT_IDENTIFIERS.natural_key).to_pylist()
    return sorted(
        (r["instrument_id"], r["id_value"], r["valid_date"], r["valid_to"])
        for r in rows
        if r["id_scheme"] == "source_symbol"
        and (r["valid_to"] is None or r["valid_to"] > r["valid_date"])
    )


def test_history_then_massive_twice_then_a_restated_load(world, capsys):
    cal, paths, cfg = world
    # pass 1: the history, then a Massive night
    assert run("load-history", "--dir", str(paths["export"]), "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    assert publish(cfg) > 0
    nightly(cal)
    assert map_build_publish(cfg) > 0
    # every code of the store is declared, by the step that landed its rows
    with Store.open(cfg) as store:
        declared = published_sources(store)
        codes = {
            c
            for name in ("prices", "fetch_log", "instrument_identifiers")
            for c in store.read_asof(name)["source_code"].to_pylist()
        }
    assert codes == {HISTORY, "massive"} and codes <= set(declared)
    assert declared[HISTORY].origin == "file"
    first = report(paths["reports"])
    assert first["error"] is None and first["coverage"]["sessions"] > 0
    assert first["mapping"]["listed_not_priced"] == {"massive": {"listed_not_priced": 2}}
    assert "unusable_cash_actions" not in first["reasons"]

    # one instrument per company across the junction, and the history's dead name corroborated
    windows = open_windows(cfg)
    by_value = {v: i for i, v, _, _ in windows}
    assert by_value["massive:AAA"] in {i for i, v, _, _ in windows if v.startswith(HISTORY)}
    as_of = datetime.now(UTC)
    with Store.open(cfg) as store:
        coverage = pipeline.store_coverage(
            store, index_code="IDX1", as_of=as_of,
            precedence=(HISTORY, "massive"), snapshot_precedence=(HISTORY,),
        )  # fmt: skip
        m = load_market_inputs(store, as_of=as_of)
    assert "delisted" in {r["reason"] for r in coverage.per_member.to_pylist()}
    iv = membership_intervals(m.snapshots, m.identifiers, index_code="IDX1", as_of=as_of)
    rp = resolve_prices(m.prices, m.identifiers, as_of=as_of, precedence=(HISTORY, "massive"))
    days = sessions("XNYS", cal.days[0], cal.days[-1])
    covered = fetch_coverage(
        m.fetch_log, m.identifiers, as_of=as_of, sessions=days,
        corroborating_sources=pipeline.corroborating_codes(declared),
    )  # fmt: skip
    exits = delisting_exits(iv, rp, days, fetch_coverage=covered)
    assert [r["exit_date"] for r in exits.to_pylist()] == [cal.bbb_last]

    # pass 2, the same inputs: nothing new is written
    assert map_build_publish(cfg) == 0
    second = report(paths["reports"])
    assert second["reasons"] == first["reasons"]
    assert open_windows(cfg) == windows

    # a restated load of the same export: no window moves, the mapping writes nothing
    published = paths["store"].parent / "published_snapshots.parquet"
    with Store.open(cfg) as store:
        pq.write_table(store.read_asof("index_snapshots"), published)
    argv = ("load-history", "--dir", str(paths["export"]), "--previous-snapshots", str(published))
    assert run(*argv, "--write") == EXIT_OK
    capsys.readouterr()
    assert run("map", "--write") in (EXIT_OK, EXIT_DEGRADED)
    assert "identifiers=0 " in capsys.readouterr().out
    publish(cfg)
    assert open_windows(cfg) == windows
    assert run("report", "--index", "IDX1") == EXIT_ERROR  # two sources: --precedence needed
    assert "pass --precedence" in capsys.readouterr().err


# --- the review calendar and dated changes through the store ------------------------------------

# member -> (name, composite FIGI); every one invented. SPX: AAA throughout; BBB enters by a
# dated public change (2020-02-10); CCC enters at the March 2020 review (effective 2020-03-23),
# no public row: the calendar dates it.
CAL_MEMBERS = {
    "AAA UN Equity": ("Alpha Widgets Inc", "BBG000SYNC01"),
    "BBB UN Equity": ("Beta Widgets Corp", "BBG000SYNC02"),
    "CCC UN Equity": ("Gamma Widgets Inc", "BBG000SYNC03"),
}
CAL_SNAPSHOTS = {
    date(2020, 1, 31): ("AAA UN Equity",),
    date(2020, 2, 28): ("AAA UN Equity", "BBB UN Equity"),
    date(2020, 3, 31): ("AAA UN Equity", "BBB UN Equity", "CCC UN Equity"),
}


@pytest.fixture
def calendar_world(tmp_path, monkeypatch):
    from market_data.index_changes import PUBLIC_CHANGES_COLUMNS

    paths = {k: tmp_path / k for k in ("reports", "store", "export")}
    cfg = StoreConfig(data_root=paths["store"], catalog=str(tmp_path / "meta.ducklake"))
    for c in (*MARKET_CONTRACTS, SOURCES):
        approve_contract(cfg, c, "test")
    for name, value in (
        ("MOF_MARKET_REPORTS", paths["reports"]),
        ("OPEN_DATA_STORE_DATA_ROOT", paths["store"]),
        ("OPEN_DATA_STORE_CATALOG", cfg.catalog),
        ("MOF_MARKET_TOKEN_SALT", SALT),
        ("MOF_MARKET_ADAPTERS", ""),
    ):
        monkeypatch.setenv(name, str(value))
    for var in ("MOF_MARKET_ARCHIVE", "MOF_MARKET_MANUAL_MAPPING"):
        monkeypatch.delenv(var, raising=False)
    export = paths["export"]
    export.mkdir()
    manifest = {
        "export_time": "2020-04-02T18:00:00+00:00",
        "adjustment": "none",
        "dates_timezone": "exchange",
        "dividends": "gross",
        "source_description": "synthetic calendar export",
        "source_code": HISTORY,
        "licence": "synthetic broker terms (fake data)",
    }
    (export / "manifest.json").write_text(json.dumps(manifest))
    with (export / "securities.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["member_id", "name", "composite_figi", "exchange_code", "last_ticker"])
        for member, (name, figi) in CAL_MEMBERS.items():
            w.writerow([member, name, figi, "UN", member.split()[0]])
    with (export / "index_snapshots.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["date", "index", "member_id", "weight"])
        for day, members in CAL_SNAPSHOTS.items():
            for member in members:
                w.writerow([day.isoformat(), "SPX", member, ""])
    public = tmp_path / "public_changes.csv"
    with public.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(PUBLIC_CHANGES_COLUMNS)
        w.writerow(["SPX", "add", "BBB", "Beta Widgets Corp", "2020-02-10", "", "", "w"])
    return paths, cfg, public


def test_end_to_end_calendar_membership(calendar_world):
    paths, cfg, public = calendar_world
    assert run("load-history", "--dir", str(paths["export"]), "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    argv = ("index-reference", "--export", str(paths["export"]), "--public-changes", str(public))
    assert run(*argv, "--write") == EXIT_OK
    assert publish(cfg) > 0

    as_of = datetime.now(UTC)
    with Store.open(cfg) as store:
        m = load_market_inputs(store, as_of=as_of)
    assert m.calendar.num_rows and m.changes.num_rows == 1

    def starts(**shift) -> list[date]:
        iv = membership_intervals(
            m.snapshots, m.identifiers, index_code="SPX", as_of=as_of, **shift
        )
        return sorted(iv["valid_from"].to_pylist())

    strict = starts()
    assert strict == [date(2020, 1, 31), date(2020, 2, 28), date(2020, 3, 31)]
    shifted = starts(calendar=m.calendar, changes=m.changes)
    # BBB at its confirmed change, CCC at the review's effective date
    assert shifted == [date(2020, 1, 31), date(2020, 2, 10), date(2020, 3, 23)]

    # the same inputs again: nothing new
    assert run(*argv, "--write") == EXIT_OK
    assert publish(cfg) == 0


# --- upgrading a store from before declarations (final review, Ruling 18) ----------------------


def publish_as_before_declarations(paths, cfg) -> None:
    """Publish the landed batches as the previous release did: no ``sources`` batch, the
    OpenFIGI-derived labels and the cik link under the series' own source (the old rule)."""
    import dataclasses
    import shutil

    from open_data_store.writer.batch import write_batch

    landing = paths["store"] / "landing"
    for batch in (landing / SOURCES.table_name).glob("*"):
        shutil.rmtree(batch)
    for batch in list((landing / INSTRUMENT_IDENTIFIERS.table_name).glob("*")):
        rows = pq.read_table(batch / "data.parquet").to_pylist()
        for r in rows:
            if r["source_code"] in ("openfigi", "sec"):
                r["source_code"] = HISTORY
        shutil.rmtree(batch)
        table = pa.Table.from_pylist(rows, schema=INSTRUMENT_IDENTIFIERS.schema)
        write_batch(
            INSTRUMENT_IDENTIFIERS, table, landing_root=landing, run_id="old", producer="old"
        )
    contracts = {
        (c.name, c.major): dataclasses.replace(c, requires_declared_source=False)
        for c in MARKET_CONTRACTS
    }
    result = publish_pending(cfg, contracts=contracts)
    assert result.exit_code == 0 and not result.quarantined


class SpyFigi:
    jobs: list = []
    keyed = True

    @classmethod
    def from_env(cls):
        return cls()

    def map(self, jobs):
        SpyFigi.jobs.extend(jobs)
        return [{"warning": "No identifier found."} for _ in jobs]

    def close(self) -> None:
        pass


def test_upgrading_a_store_without_declarations(world, monkeypatch, capsys):
    from market_data.resolve import openfigi

    cal, paths, cfg = world
    # one member filed without a composite FIGI: a series the OpenFIGI selection must skip
    # because its code is a file source's, not because a FIGI was observed
    securities = paths["export"] / "securities.csv"
    securities.write_text(securities.read_text().replace(FIGI["CCC"][0], ""))
    # the previous release: a history load, a Massive night, map and build, all published
    assert run("load-history", "--dir", str(paths["export"]), "--write") == EXIT_OK
    assert run("map", "--write", "--no-existing") in (EXIT_OK, EXIT_DEGRADED)
    publish_as_before_declarations(paths, cfg)
    nightly(cal)
    assert run("map", "--write") in (EXIT_OK, EXIT_DEGRADED)
    publish_as_before_declarations(paths, cfg)
    assert run("build", "--write", "--source", "massive") in (EXIT_OK, EXIT_DEGRADED)
    publish_as_before_declarations(paths, cfg)
    # the previous release kept no declaration in the history load's run directory
    for saved in (paths["reports"] / "runs").glob(f"*/{pipeline.DECLARATION_FILE}"):
        saved.unlink()
    with Store.open(cfg) as store:
        assert not store.is_published(SOURCES.table_name)
        held = {
            c
            for name in ("prices", "fetch_log", "instrument_identifiers")
            for c in store.read_asof(name)["source_code"].to_pylist()
        }
        ids = store.read_asof("instrument_identifiers")
    assert HISTORY in held and "openfigi" not in held  # old-rule labels
    assert HISTORY in {r["source_code"] for r in ids.to_pylist() if r["id_scheme"] == "ticker"}

    # after the upgrade, before declaring: map refuses (dry run too), nothing sent to OpenFIGI
    monkeypatch.setattr(openfigi, "OpenFigiClient", SpyFigi)
    SpyFigi.jobs = []
    landed = sorted((paths["store"] / "landing").rglob("*"))
    for write in ((), ("--write",)):
        capsys.readouterr()
        assert run("map", "--openfigi", *write) == EXIT_ERROR
        err = capsys.readouterr().err
        assert "UndeclaredSourceError" in err and HISTORY in err and "t_" not in err
    assert SpyFigi.jobs == []
    assert sorted((paths["store"] / "landing").rglob("*")) == landed  # nothing landed
    assert run("report", "--index", "IDX1", "--precedence", HISTORY, "massive") == EXIT_ERROR
    assert "UndeclaredSourceError" in capsys.readouterr().err

    # declare (the manifest's code is the rows' code; --installed every other code held)
    installed = sorted(held - {HISTORY})
    assert installed == ["massive"]
    assert run("declare", "--from-manifest", str(paths["export"]), "--write") == EXIT_OK
    assert run("declare", "--installed", *installed, "--write") == EXIT_OK
    assert publish(cfg) == len(held)
    with Store.open(cfg) as store:
        assert None not in describe_sources(store, present=sorted(held)).values()
        vintages = store.read_asof(SOURCES.table_name).num_rows

    # then map and build: nothing re-emitted, no new sources vintage, twice
    for _ in range(2):
        capsys.readouterr()
        assert map_build_publish(cfg) == 0
        assert "identifiers=0 " in capsys.readouterr().out
        with Store.open(cfg) as store:
            assert store.read_asof(SOURCES.table_name).num_rows == vintages
    # declared now: map --openfigi may ask about adapter tickers, never a history token (CCC,
    # filed without a composite FIGI, is unmapped: only its prices carry its token)
    with Store.open(cfg) as store:
        mine = store.read_asof("prices", filters={"source_code": [HISTORY]})
    tokens = set(mine["source_symbol"].to_pylist())
    assert len(tokens) == len(FIGI)
    SpyFigi.jobs = []
    assert run("map", "--openfigi") in (EXIT_OK, EXIT_DEGRADED)
    assert not {j["idValue"] for j in SpyFigi.jobs} & tokens


# --- the README's quick start -------------------------------------------------------------------

README = Path(__file__).parents[1] / "README.md"


def quick_start() -> tuple[str, str]:
    """The commands and the Python of the README's quick start, as they are."""
    text = README.read_text(encoding="utf-8")
    section = text[text.index("\n## Quick start") :]
    section = section[: section.index("\n## ", 2)]
    blocks = re.findall(r"^```(bash|python)\n(.*?)^```$", section, re.M | re.S)
    assert [kind for kind, _ in blocks] == ["bash", "bash", "bash", "python"]
    return "".join(code for kind, code in blocks if kind == "bash"), blocks[-1][1]


@pytest.mark.skipif(shutil.which("bash") is None, reason="the quick start is for a shell")
def test_the_quick_start_of_the_readme(tmp_path):
    """From an empty store to the members of June 2016, by the README's own commands in a shell: the
    first that fails stops the test. Wikipedia's pages are the recorded ones and Massive is invented
    (``quick_start_cli``); the store and its publisher are real."""
    commands, code = quick_start()
    tests = Path(__file__).parent
    programs = {
        "market-data": f'"{tests / "quick_start_cli.py"}"',
        "open-data-store": "-m open_data_store.cli",
        "python": "",
    }
    (tmp_path / "bin").mkdir()
    for name, what in programs.items():
        program = tmp_path / "bin" / name
        program.write_text(f'#!/bin/sh\nexec "{sys.executable}" {what} "$@"\n')
        program.chmod(0o755)
    script = f"set -e\n{commands}\npython - <<'END'\n{code}\nEND\n"
    kept = {
        name: os.environ[name] for name in ("LANG", "SYSTEMROOT", "TMPDIR") if name in os.environ
    }
    env = kept | {
        "HOME": str(tmp_path),
        "PATH": f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}",
        "PYTHONPATH": os.pathsep.join([str(Path(cli.__file__).parents[1]), str(tests)]),
    }
    done = subprocess.run(["bash"], input=script, env=env, cwd=tmp_path, text=True,
                          capture_output=True, timeout=600)  # fmt: skip
    print(done.stdout, done.stderr)
    assert done.returncode == 0, done.stderr
    line = next(line for line in done.stdout.splitlines() if line.startswith("compositions: "))
    assert line.startswith("compositions: ok source=wikipedia requests=4 ")
    assert " unresolved_today=0 " in line and " SPX=good NDX=good " in line
    assert done.stdout.splitlines()[-3:] == [
        "503 members today",
        "336 members of June 2016 have an instrument",
        "280 symbols had none at some time: AA ...",
    ]
