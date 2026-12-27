"""``market-data repair`` on a real store (a file catalogue), the publisher between the steps."""

import fcntl
import json
import shutil
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from open_data_store.config import StoreConfig
from open_data_store.contracts.standard.market import (
    CORPORATE_ACTIONS,
    INSTRUMENT_IDENTIFIERS,
    PRICES,
)
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.market.returns import resolve_actions, resolve_prices, total_return
from open_data_store.publisher import approve_contract, publish_pending
from open_data_store.reader import Store
from open_data_store.sources import SourceInfo, sources_table
from open_data_store.writer.batch import write_batch
from repair_rows import CODE, ONE, TWO, actions, identifiers, mapped, order, price, prices
from test_repair_draft import AT, DAYS, TRUE, parted, span, spin, stored, typed, value

from market_data.cli import main
from market_data.repair import command
from market_data.repair.file import read_repair, write_repair

CONTRACTS = (SOURCES, INSTRUMENT_IDENTIFIERS, PRICES, CORPORATE_ACTIONS)
PRIVATE = ("S1", "S2", "secret-name", CODE, ONE, str(TRUE[60]), DAYS[60].isoformat())


class Place:
    def __init__(self, root):
        self.root = root
        self.cfg = StoreConfig(data_root=root / "store", catalog=str(root / "meta.ducklake"))
        self.reports, self.landing = root / "reports", self.cfg.landing
        self.file, self.orders = root / "secret-name.csv", root / "secret-name.json"

    def land(self, contract, table, run_id="r1"):
        return write_batch(contract, table, landing_root=self.landing, run_id=run_id, producer="t")

    def publish(self):
        rep = publish_pending(self.cfg)
        assert rep.exit_code == 0, rep.to_json()
        return rep

    def closes(self, as_of=None):
        with Store.open(self.cfg) as s:
            t = s.read_asof("prices", as_of, filters={"source_symbol": "S1"})
        return {r["valid_date"]: r["close"] for r in t.to_pylist()}

    def draft(self, orders):
        self.orders.write_text(json.dumps(orders))
        return main(["repair", "draft", "--orders", str(self.orders), "--out", str(self.file)])

    def sha(self, path=None):
        import hashlib

        return hashlib.sha256((path or self.file).read_bytes()).hexdigest()

    def run(self, verb, *flags, path=None, sha=None):
        path = path or self.file
        return main(
            ["repair", verb, "--file", str(path), "--sha256", sha or self.sha(path), *flags]
        )

    def private(self, name):
        return sorted((self.reports / "runs").glob(f"*/{name}"))

    def batches(self, table="prices_v1"):
        d = self.landing / table
        return list(d.iterdir()) if d.is_dir() else []


@pytest.fixture(scope="module")
def published(tmp_path_factory):
    """A store holding a wrong stretch of S1, and S2 of another company."""
    place = Place(tmp_path_factory.mktemp("seed"))
    for c in CONTRACTS:
        approve_contract(place.cfg, c, "test")
    info = [SourceInfo(code=CODE, licence="own")]
    place.land(SOURCES, sources_table(info, known_at=datetime(2026, 1, 1, tzinfo=UTC)))
    place.land(INSTRUMENT_IDENTIFIERS, identifiers([mapped(), mapped(TWO, "S2")]))
    place.land(PRICES, prices(stored() + [price(DAYS[60], 77.7, "S2")]))
    place.publish()
    return place


@pytest.fixture
def place(published, tmp_path, monkeypatch):
    new = Place(tmp_path)
    shutil.copytree(published.cfg.data_root, new.cfg.data_root)
    # the catalogue records its data path: point the copy at its own files
    import duckdb

    con = duckdb.connect(published.cfg.catalog, read_only=True)
    con.close()
    shutil.copyfile(published.cfg.catalog, new.cfg.catalog)
    con = duckdb.connect(new.cfg.catalog)
    con.execute(
        "UPDATE ducklake_metadata SET value = ? WHERE key = 'data_path'",
        [f"{new.cfg.lake_data.as_posix()}/"],
    )
    con.close()
    monkeypatch.setenv("OPEN_DATA_STORE_DATA_ROOT", str(new.cfg.data_root))
    monkeypatch.setenv("OPEN_DATA_STORE_CATALOG", new.cfg.catalog)
    monkeypatch.setenv("MOF_MARKET_REPORTS", str(new.reports))
    return new


def _refused(capsys, code):
    err = capsys.readouterr().err
    assert f"refused: {code}" in err, err


def test_a_scale_repaired_from_the_order_to_the_reader(place, capsys):
    before, was = datetime.now(UTC), place.closes()
    assert place.draft([span()]) == 0
    assert f"sha256={place.sha()}" in capsys.readouterr().out
    assert place.run("apply") == 0  # a dry run
    assert place.batches() == [] and place.closes() == was
    assert place.run("verify") == 3
    assert place.run("apply", "--write") == 0
    assert place.closes() == was  # landed, not published
    (published,) = place.publish().published
    assert published["rows"] == 100
    assert place.closes() == dict(zip(DAYS, TRUE, strict=True))
    assert place.closes(before) == was  # what was known then does not change
    assert place.run("verify") == 0
    (record,) = place.private("record.json")
    kept = json.loads(record.read_text())
    assert kept["batch_id"] == published["batch_id"] and kept["sha256"] == place.sha()
    assert (record.parent / "repair.csv").read_bytes() == place.file.read_bytes()
    with Store.open(place.cfg) as s:
        log = s.con.execute(
            "SELECT run_id, rows FROM lake.ref.batches WHERE producer = 'market-data-repair'"
        ).fetchall()
    assert log == [(kept["run_id"], 100)] and kept["run_id"].endswith(place.sha())
    out = capsys.readouterr()
    assert not [x for x in PRIVATE if x in out.out + out.err]


def test_the_same_repair_twice(place, capsys):
    place.draft([span()])
    assert place.run("apply", "--write") == 0
    capsys.readouterr()
    assert place.run("apply", "--write") == 1  # not published yet
    _refused(capsys, "landing_not_empty")
    assert len(place.batches()) == 1
    place.publish()
    other = place.root / "other-name.csv"
    shutil.copyfile(place.file, other)
    for path in (place.file, other):
        assert place.run("apply", "--write", path=path) == 1
        _refused(capsys, "already_applied")
    reworded = place.root / "reworded.csv"
    write_repair(
        reworded, [replace(x, reason="again") for x in read_repair(place.file, place.sha())]
    )
    assert place.run("apply", "--write", path=reworded) == 1
    _refused(capsys, "already_repaired")
    place.file.unlink()
    assert place.draft([span()]) == 1  # the order itself, once more
    assert "0:changed_since_scan" in capsys.readouterr().out
    assert not place.file.exists() and place.batches() == []


def test_undo_is_the_swapped_file(place):
    was = place.closes()
    place.draft([span()])
    place.run("apply", "--write")
    place.publish()
    undo = place.root / "undo.csv"
    lines = read_repair(place.file, place.sha())
    write_repair(undo, [replace(x, old_value=x.new_value, new_value=x.old_value) for x in lines])
    assert place.run("apply", "--write", path=undo) == 0
    place.publish()
    assert place.closes() == was
    assert place.run("verify", path=undo) == 0 and place.run("verify") == 3


def test_the_store_changed_between_the_draft_and_the_repair(place, capsys):
    place.draft([span()])
    late = price(DAYS[60], 1.11, known_at=datetime(2026, 11, 20, tzinfo=UTC))
    place.land(PRICES, prices([late]))
    place.publish()
    assert place.run("apply", "--write") == 1
    _refused(capsys, "old_value_mismatch (1 line(s))")
    assert place.batches() == []
    (refusals,) = place.private("refusals.csv")
    assert "1.11" in refusals.read_text() and refusals.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("table", ["prices_v1", "corporate_actions_v1"])
def test_a_waiting_batch_refuses_the_repair(place, capsys, table):
    place.draft([span()])
    (place.landing / table / ("0" * 32)).mkdir(parents=True)
    for flags in ((), ("--write",)):
        assert place.run("apply", *flags) == 1
        _refused(capsys, "landing_not_empty")


def test_a_staged_landing_does_not_hide_the_stores_own(place, capsys):
    place.draft([span()])
    (place.landing / "prices_v1" / ("0" * 32)).mkdir(parents=True)
    staged = place.root / "staged"
    assert place.run("apply", "--write", "--landing", str(staged)) == 1
    _refused(capsys, "landing_not_empty")


@pytest.mark.parametrize(
    "where, code",
    [("reports/.daily.lock", "daily_job_running"), ("store/landing/.publisher.lock", "publisher")],
)
def test_nothing_else_may_run(place, capsys, where, code):
    place.draft([span()])
    lock = place.root / where
    with open(lock, "a") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        assert place.run("apply", "--write") == 1
    _refused(capsys, code)
    assert place.batches() == []


def test_the_landing_is_read_before_the_store(place, monkeypatch):
    """Under the locks, a batch published meanwhile cannot leave the repair on a stale row."""
    place.draft([span()])
    calls = []
    waiting, check = command._waiting, command._check
    monkeypatch.setattr(command, "_waiting", lambda x: calls.append("landing") or waiting(x))
    monkeypatch.setattr(command, "_check", lambda *a: calls.append("store") or check(*a))
    real = command._locked
    monkeypatch.setattr(command, "_locked", lambda p, c: calls.append(p.name) or real(p, c))
    assert place.run("apply", "--write") == 0
    assert calls == [".daily.lock", ".publisher.lock", "landing", "store"]


def test_refused_orders_leave_their_evidence_in_private(place, capsys):
    o = span(kind="drop", factor=None)
    assert place.draft([o, span(instrument_id=None, ticker="S2")]) == 1
    out = capsys.readouterr()
    assert "refused orders=2/2 0:removal_not_supported 1:identity_missing" in out.out
    assert not [x for x in PRIVATE if x in out.out + out.err]
    (evidence,) = place.private("draft.json")
    assert json.loads(evidence.read_text())[1]["refused"] == "identity_missing"


def test_an_unexpected_error_prints_its_type_only(place, capsys):
    missing = place.root / "secret-name-2.csv"
    assert place.run("apply", path=missing, sha="0" * 64) == 1
    err = capsys.readouterr().err
    assert "FileNotFoundError" in err and "secret-name" not in err


def test_an_ambiguous_mapping_is_a_refusal_without_a_name(place, capsys):
    place.draft([span()])
    place.land(INSTRUMENT_IDENTIFIERS, identifiers([mapped(TWO)]))
    place.publish()
    capsys.readouterr()
    assert place.run("apply") == 1
    err = capsys.readouterr().err
    assert "instrument_mismatch" in err and not [x for x in PRIVATE if x in err]


def test_a_missing_split_is_added_once(place, capsys):
    assert (
        place.draft(
            [
                order(
                    kind="split",
                    day=DAYS[10].isoformat(),
                    factor=1.5,
                    reviewed_days=[DAYS[10].isoformat()],
                )
            ]
        )
        == 0
    )
    assert place.run("apply", "--write") == 0
    place.publish()
    with Store.open(place.cfg) as s:
        (row,) = s.read_asof("corporate_actions").to_pylist()
    assert (row["ratio_old"], row["ratio_new"], row["valid_date"]) == (1.0, 1.5, DAYS[10])
    assert place.run("verify") == 0
    capsys.readouterr()
    assert place.run("apply", "--write") == 1
    _refused(capsys, "already_applied")


THREE = "mof:" + "3" * 32


def _spun_off(place, *acts):
    """S3 loses 7.0 the day it spins N3 off; N3 first closes at 14.0."""
    names = {"S1": "S3", "N1": "N3"}
    rows = [{**r, "source_symbol": names[r["source_symbol"]]} for r in parted(7.0)]
    four = "mof:" + "4" * 32
    place.land(INSTRUMENT_IDENTIFIERS, identifiers([mapped(THREE, "S3"), mapped(four, "N3")]), "r2")
    place.land(PRICES, prices(rows), "r2")
    place.land(CORPORATE_ACTIONS, actions([{**a, "source_symbol": "S3"} for a in acts]), "r2")
    place.publish()
    return {"source_symbol": "S3", "instrument_id": THREE}, {
        "source_code": CODE, "source_symbol": "N3", "instrument_id": four}  # fmt: skip


def _that_day(place, as_of=None):
    """The return of the day and its flags, as a reader gets them."""
    as_of = as_of or datetime.now(UTC)
    with Store.open(place.cfg) as s:
        p, a, i = (s.read_asof(t, as_of) for t in
                   ("prices", "corporate_actions", "instrument_identifiers"))  # fmt: skip
    p = resolve_prices(p, i, as_of=as_of, precedence=[])
    a = resolve_actions(a, i, as_of=as_of, precedence=[])
    rows = total_return(p, a, p.select(["session_date"])).to_pylist()
    index = {r["session_date"]: r for r in rows if r["instrument_id"] == THREE}
    now, before = index[DAYS[AT]], index[DAYS[AT - 1]]
    return now["tr_index"] / before["tr_index"] - 1, now["flags"]


def test_a_spin_off_value_reaches_the_reader_and_comes_back(place, capsys):
    own, new = _spun_off(place, spin(currency=None))
    lost, flags = _that_day(place)
    assert lost < -0.15 and flags == "spin_off_unvalued"
    before = datetime.now(UTC)
    assert place.draft([value(spun_off=new, **own)]) == 0
    assert place.run("apply", "--write") == 0
    place.publish()
    assert place.run("verify") == 0
    kept, flags = _that_day(place)
    assert abs(kept) < 0.02 and flags is None
    assert _that_day(place, before) == (lost, "spin_off_unvalued")
    out = capsys.readouterr()
    assert not [x for x in (*PRIVATE, "S3", "N3", "14.0", "7.0") if x in out.out + out.err]
    undo = place.root / "undo.csv"
    lines = read_repair(place.file, place.sha())
    write_repair(undo, [replace(x, old_value=x.new_value, new_value=x.old_value) for x in lines])
    assert place.run("apply", "--write", path=undo) == 0
    place.publish()
    assert _that_day(place) == (lost, "spin_off_unvalued")


def test_an_unknown_value_is_flagged_for_the_reader(place):
    own, _ = _spun_off(place, spin(3.0), spin(7.0, seq=1))
    assert _that_day(place)[1] is None
    assert place.draft([typed(None, **own)]) == 0
    assert place.run("apply", "--write") == 0
    place.publish()
    kept, flags = _that_day(place)
    assert abs(kept) < 0.02 and flags == "spin_off_unvalued"


def test_no_reports_directory(place, monkeypatch, capsys):
    place.draft([span()])
    monkeypatch.delenv("MOF_MARKET_REPORTS")
    assert place.run("apply") == 0
    assert place.run("apply", "--write") == 1
    _refused(capsys, "no_reports_directory")


def test_verify_wants_the_ledger_not_only_the_values(place, capsys):
    """The same values from another hand are not this repair."""
    place.draft([span()])
    lines = read_repair(place.file, place.sha())
    now = datetime.now(UTC)
    place.land(PRICES, prices(price(x.valid_date, x.new_value, known_at=now) for x in lines))
    place.publish()
    assert place.run("verify") == 3
    assert "lines=100/100 batches=0" in capsys.readouterr().out


def test_nothing_private_goes_inside_a_checkout(place, capsys, monkeypatch):
    place.draft([span()])
    repo = place.root / "repo"
    (repo / ".git").mkdir(parents=True)
    capsys.readouterr()
    assert place.run("apply", "--write", "--landing", str(repo / "staged")) == 1
    _refused(capsys, "inside_git_checkout")
    assert not (repo / "staged").exists()
    (place.cfg.data_root / ".git").mkdir()  # the store's own landing, the batch staged elsewhere
    assert place.run("apply", "--landing", str(place.root / "staged")) == 1
    _refused(capsys, "inside_git_checkout")
    (place.cfg.data_root / ".git").rmdir()
    inside = repo / "one.csv"
    shutil.copyfile(place.file, inside)
    assert place.run("apply", path=inside) == 1
    _refused(capsys, "inside_git_checkout")
    place.file.unlink()
    orders, place.orders = place.orders, repo / "orders.json"
    assert place.draft([span()]) == 1
    _refused(capsys, "inside_git_checkout")
    place.orders = orders
    monkeypatch.setenv("MOF_MARKET_REPORTS", str(repo / "reports"))
    assert place.draft([span()]) == 1
    _refused(capsys, "inside_git_checkout")
    assert not (repo / "reports").exists() and not place.file.exists()


def test_the_days_the_operator_vouched_for_are_counted(place, capsys):
    assert place.draft([span()]) == 0
    assert " reviewed=0 " in capsys.readouterr().out
