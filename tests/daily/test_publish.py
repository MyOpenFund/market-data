"""Daily publication: market-only publish, catalogue dump, retention, lock retries, fingerprints.

File-catalogue stores, synthetic everything."""

from __future__ import annotations

import dataclasses
import fcntl
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from open_data_store.config import StoreConfig
from open_data_store.publisher import approve_contract
from open_data_store.reader import Store

from market_data.daily import publish as pub
from market_data.daily.publish import (
    MARKET_CONTRACTS,
    MARKET_TABLES,
    DumpError,
    FingerprintCheck,
    PublishError,
    dump_catalog,
    fingerprint_mismatches,
    prune_dumps,
    publish_market,
)

NOW = datetime(2026, 12, 2, 6, 30, 5, tzinfo=UTC)


@pytest.fixture
def cfg(tmp_path) -> StoreConfig:
    cfg = StoreConfig(data_root=tmp_path / "store", catalog=str(tmp_path / "meta.ducklake"))
    for c in MARKET_CONTRACTS:
        approve_contract(cfg, c, "test")
    return cfg


def test_market_tables_derived():
    assert MARKET_TABLES == tuple(c.table_name for c in MARKET_CONTRACTS)
    assert len(set(MARKET_TABLES)) == 5
    assert {"prices_v1", "sources_v1"} <= set(MARKET_TABLES)


def test_dump_file_catalogue_copies(cfg, tmp_path):
    out = dump_catalog(cfg, tmp_path / "bk", NOW)
    assert out.name == "market-daily-20261202T063005Z.dump"
    assert out.read_bytes() == Path(cfg.catalog).read_bytes()
    assert not list((tmp_path / "bk").glob("*.part"))


def test_dump_failure_raises_and_leaves_no_file(tmp_path):
    cfg = StoreConfig(data_root=tmp_path, catalog=str(tmp_path / "missing.ducklake"))
    with pytest.raises(DumpError) as e:
        dump_catalog(cfg, tmp_path / "bk", NOW)
    assert "missing.ducklake" not in str(e.value)
    assert list((tmp_path / "bk").iterdir()) == []


def test_dump_postgres_password_in_env_only(tmp_path):
    cfg = StoreConfig(
        data_root=tmp_path,
        catalog="postgres:dbname=lake_catalog host=db.example user=u password=s3cret-pw",
    )
    seen = {}

    def run(argv, env):
        seen["argv"], seen["env"] = list(argv), dict(env)
        Path(argv[argv.index("-f") + 1]).write_bytes(b"dump")
        return 0

    out = dump_catalog(cfg, tmp_path / "bk", NOW, run=run)
    assert out.read_bytes() == b"dump"
    assert seen["env"] == {"PGPASSWORD": "s3cret-pw"}
    assert not any("s3cret-pw" in a for a in seen["argv"])
    assert seen["argv"][:3] == ["pg_dump", "-Fc", "-w"]
    assert ["-h", "db.example", "-U", "u", "-d", "lake_catalog"] == seen["argv"][3:9]
    assert not list((tmp_path / "bk").glob("*.part"))


def test_dump_postgres_failure_no_secret_no_part(tmp_path):
    cfg = StoreConfig(data_root=tmp_path, catalog="postgres:dbname=d user=u password=s3cret-pw")

    def run(argv, env):
        Path(argv[argv.index("-f") + 1]).write_bytes(b"half")
        return 3

    with pytest.raises(DumpError) as e:
        dump_catalog(cfg, tmp_path / "bk", NOW, run=run)
    assert "s3cret-pw" not in str(e.value)
    assert "3" in str(e.value)
    assert list((tmp_path / "bk").iterdir()) == []


def test_prune_only_own_old_dumps(tmp_path):
    bk = tmp_path / "bk"
    bk.mkdir()
    old = (NOW - timedelta(days=40)).strftime("%Y%m%dT%H%M%SZ")
    new = (NOW - timedelta(days=2)).strftime("%Y%m%dT%H%M%SZ")
    a, b = bk / f"market-daily-{old}.dump", bk / f"market-daily-{new}.dump"
    foreign = bk / f"lake_catalog-{old}.dump"
    for f in (a, b, foreign):
        f.write_bytes(b"x")
    assert prune_dumps(bk, 30, NOW) == [a]
    assert not a.exists() and b.exists() and foreign.exists()


def test_publish_clean_returns_report(cfg):
    rep = publish_market(cfg, retries=0, wait_s=0)
    assert rep.exit_code == 0


def _hold(cfg):
    cfg.landing.mkdir(parents=True, exist_ok=True)
    fh = open(cfg.landing / ".publisher.lock", "w")  # noqa: SIM115
    fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return fh


def test_publish_retries_busy_lock(cfg):
    fh = _hold(cfg)
    sleeps: list[float] = []

    def sleep(s):
        sleeps.append(s)
        if len(sleeps) == 2:
            fh.close()  # releases the flock

    rep = publish_market(cfg, retries=5, wait_s=7.0, sleep=sleep)
    assert sleeps == [7.0, 7.0]
    assert rep.exit_code == 0


def test_publish_lock_never_free_errors(cfg):
    fh = _hold(cfg)
    sleeps: list[float] = []
    try:
        with pytest.raises(PublishError, match="busy"):
            publish_market(cfg, retries=3, wait_s=1.0, sleep=sleeps.append)
    finally:
        fh.close()
    assert sleeps == [1.0, 1.0, 1.0]


def test_other_fatal_is_not_retried(cfg, monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr(pub, "MARKET_TABLES", ("nope_v9",))
    with pytest.raises(PublishError, match="fatal"):
        publish_market(cfg, retries=3, wait_s=1.0, sleep=sleeps.append)
    assert sleeps == []


def test_foreign_batches_left(cfg):
    (cfg.landing / "fundamentals_v3" / "batch-x").mkdir(parents=True)
    rep = publish_market(cfg, retries=0, wait_s=0)
    assert rep.left_pending == {"fundamentals_v3": 1}
    assert (cfg.landing / "fundamentals_v3" / "batch-x").is_dir()


def test_fingerprint_all_approved(cfg):
    with Store(cfg) as store:
        assert fingerprint_mismatches(store) == FingerprintCheck([], [])


def test_fingerprint_differs_detected(cfg, monkeypatch):
    changed = dataclasses.replace(pub.PRICES, licence="other terms")
    monkeypatch.setattr(
        pub, "MARKET_CONTRACTS", (changed, *[c for c in MARKET_CONTRACTS if c is not pub.PRICES])
    )
    with Store(cfg) as store:
        assert fingerprint_mismatches(store) == FingerprintCheck([], [pub.PRICES.table_name])


def test_fingerprint_not_approved_listed(tmp_path):
    cfg = StoreConfig(data_root=tmp_path / "s", catalog=str(tmp_path / "m.ducklake"))
    approve_contract(cfg, pub.PRICES, "test")
    with Store(cfg) as store:
        assert fingerprint_mismatches(store) == FingerprintCheck(
            [c.table_name for c in MARKET_CONTRACTS if c is not pub.PRICES], []
        )


def test_quarantine_raises_with_counts(cfg):
    bad = cfg.landing / "prices_v1" / "batch-bad"
    bad.mkdir(parents=True)
    (bad / "manifest.json").write_text("{}")
    with pytest.raises(PublishError, match="1 quarantined") as e:
        publish_market(cfg, retries=0, wait_s=0)
    assert len(e.value.report.quarantined) == 1


def test_valid_market_batch_published(cfg):
    from open_data_store.sources import SourceInfo, sources_table
    from open_data_store.writer.batch import write_batch

    t0 = datetime(2026, 3, 1, 12, tzinfo=UTC)
    table = sources_table([SourceInfo("synthetic_src", "synthetic terms")], known_at=t0)
    write_batch(pub.SOURCES, table, landing_root=cfg.landing, run_id="r", producer="test", now=t0)
    rep = publish_market(cfg, retries=0, wait_s=0)
    assert rep.published


def test_naive_now_rejected(cfg, tmp_path):
    naive = datetime(2026, 12, 2, 6, 30)
    with pytest.raises(ValueError):
        dump_catalog(cfg, tmp_path / "bk", naive)
    with pytest.raises(ValueError):
        prune_dumps(tmp_path, 30, naive)


def _pg(tmp_path, catalog):
    return StoreConfig(data_root=tmp_path, catalog=catalog)


def test_dump_quoted_password_with_spaces(tmp_path):
    cfg = _pg(tmp_path, "postgres:dbname=d user=u password='p w x'")
    seen = {}

    def run(argv, env):
        seen["argv"], seen["env"] = list(argv), dict(env)
        Path(argv[argv.index("-f") + 1]).write_bytes(b"d")
        return 0

    dump_catalog(cfg, tmp_path / "bk", NOW, run=run)
    assert seen["env"] == {"PGPASSWORD": "p w x"}
    assert not any("p w x" in a for a in seen["argv"])
    assert "-w" in seen["argv"]


@pytest.mark.parametrize(
    "catalog",
    [
        "postgres:host=h user=u password=s3cret",  # no dbname
        "postgres:dbname=d password='s3cret user=u",  # unbalanced quote
    ],
)
def test_dump_bad_catalogue_string(tmp_path, catalog):
    called = []
    with pytest.raises(DumpError) as e:
        dump_catalog(_pg(tmp_path, catalog), tmp_path / "bk", NOW, run=lambda *a: called.append(a))
    assert "s3cret" not in str(e.value) and e.value.__context__ is None
    assert not called
    assert list((tmp_path / "bk").iterdir()) == []


def test_dump_runner_raising_hides_secret(tmp_path):
    cfg = _pg(tmp_path, "postgres:dbname=d user=u password=s3cret")

    def run(argv, env):
        Path(argv[argv.index("-f") + 1]).write_bytes(b"half")
        raise RuntimeError("boom password=s3cret")

    with pytest.raises(DumpError) as e:
        dump_catalog(cfg, tmp_path / "bk", NOW, run=run)
    assert "s3cret" not in str(e.value)
    assert "RuntimeError" in str(e.value)
    assert e.value.__context__ is None
    assert list((tmp_path / "bk").iterdir()) == []
