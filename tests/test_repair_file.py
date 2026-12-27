import hashlib
from dataclasses import replace
from datetime import date

import pytest
from repair_rows import CODE, ONE, TWO

from market_data.repair.file import COLUMNS, RepairLine, RepairRefused, read_repair, write_repair

DAY = date(2026, 10, 26)
LINE = RepairLine(
    "set", "prices", CODE, "S1", ONE, DAY, None, None, "close", 0.1 + 0.2, 1 / 3, "a, \"b\"\nc"
)  # fmt: skip
AMOUNT = replace(
    LINE, table="corporate_actions", action_type="spin_off", action_seq=1, field="amount"
)
OLD = replace(
    LINE, change="add", table="corporate_actions", action_type="split", action_seq=0,
    field="ratio_old", old_value=None, new_value=1.0,
)  # fmt: skip
NEW = replace(OLD, field="ratio_new", new_value=1.5)
FILLED = replace(AMOUNT, old_value=None, new_value=2.5)
EMPTIED = replace(AMOUNT, old_value=2.5, new_value=None)
CURRENCY = replace(AMOUNT, field="currency", old_value=None, new_value="USD")
BASIS = replace(CURRENCY, field="per_share_basis", new_value="old_share")
DIVIDEND = {"action_type": "cash_dividend_regular"}


def _refused(path, sha):
    with pytest.raises(RepairRefused) as exc:
        read_repair(path, sha)
    return exc.value


@pytest.mark.parametrize("lines", [
    [LINE], [AMOUNT], [OLD, NEW], [FILLED, CURRENCY], [EMPTIED],
    [replace(CURRENCY, old_value="USD", new_value=None)],
    [FILLED, BASIS], [EMPTIED, replace(BASIS, old_value="old_share", new_value=None)],
])  # fmt: skip
def test_a_file_reads_back_bit_identical(tmp_path, lines):
    path = tmp_path / "one.csv"
    sha = write_repair(path, lines)
    assert read_repair(path, sha) == lines
    assert path.stat().st_mode & 0o777 == 0o600
    assert sha == hashlib.sha256(path.read_bytes()).hexdigest()


def test_one_changed_byte_is_refused(tmp_path):
    path = tmp_path / "one.csv"
    sha = write_repair(path, [LINE])
    path.write_bytes(path.read_bytes().replace(b"0.333", b"0.334"))
    assert _refused(path, sha).code == "hash_mismatch"


def test_an_existing_file_is_never_overwritten(tmp_path):
    path = tmp_path / "one.csv"
    write_repair(path, [LINE])
    before = path.read_bytes()
    with pytest.raises(RepairRefused, match="file_exists"):
        write_repair(path, [AMOUNT])
    assert path.read_bytes() == before


@pytest.mark.parametrize("name", ["One.csv", "a b.csv", "one.txt", "-a.csv"])
def test_file_name(tmp_path, name):
    with pytest.raises(RepairRefused, match="bad_file_name"):
        write_repair(tmp_path / name, [LINE])


def test_never_inside_a_git_checkout(tmp_path):
    (tmp_path / ".git").mkdir()
    (tmp_path / "deep").mkdir()
    with pytest.raises(RepairRefused, match="inside_git_checkout"):
        write_repair(tmp_path / "deep" / "one.csv", [LINE])


@pytest.mark.parametrize("sha", ["", "%", "A" * 64, "0" * 63])
def test_the_hash_must_be_one(tmp_path, sha):
    write_repair(tmp_path / "one.csv", [LINE])
    assert _refused(tmp_path / "one.csv", sha).code == "bad_sha256"


BAD = {
    "nothing changes": [replace(LINE, new_value=LINE.old_value)],
    "nan": [replace(LINE, new_value=float("nan"))],
    "infinite": [replace(LINE, new_value=float("inf"))],
    "zero price": [replace(LINE, new_value=0.0)],
    "negative": [replace(LINE, old_value=-1.0)],
    "no old value": [replace(LINE, old_value=None)],
    "no reason": [replace(LINE, reason=" ")],
    "volume": [replace(LINE, field="volume")],
    "unknown table": [replace(LINE, table="index_snapshots")],
    "a price with an action": [replace(LINE, action_type="split", action_seq=0)],
    "an action without type": [replace(AMOUNT, action_type=None)],
    "an added price": [replace(LINE, change="add", old_value=None)],
    "removal": [replace(LINE, change="remove")],
    "unknown basis": [replace(AMOUNT, field="per_share_basis", old_value="old_share",
                              new_value="x")],
    "a spin-off value from nothing to nothing": [replace(FILLED, new_value=None)],
    "a price emptied": [replace(LINE, new_value=None)],
    "a dividend without old value": [replace(FILLED, **DIVIDEND)],
    "a dividend emptied": [replace(EMPTIED, **DIVIDEND)],
    "a basis from nothing to nothing": [replace(BASIS, new_value=None)],
    "a dividend's basis filled": [replace(BASIS, **DIVIDEND)],
    "a currency changed": [replace(CURRENCY, old_value="EUR")],
    "a currency from nothing to nothing": [replace(CURRENCY, new_value=None)],
    "a currency no reader knows": [replace(CURRENCY, new_value="usd")],
    "not a currency": [replace(CURRENCY, new_value="dollars")],
    "a dividend's currency": [replace(CURRENCY, **DIVIDEND)],
    "a price's currency": [replace(LINE, field="currency", old_value=None, new_value="USD")],
    "two tables": [LINE, AMOUNT],
    "the same value twice": [LINE, replace(LINE, new_value=9.0)],
    "one row, two instruments": [LINE, replace(LINE, instrument_id=TWO, field="open")],
    "half a split": [OLD],
    "a split that splits nothing": [OLD, replace(NEW, new_value=1.0)],
    "an added split with an old value": [OLD, replace(NEW, old_value=2.0)],
    "empty": [],
}  # fmt: skip


@pytest.mark.parametrize("lines", BAD.values(), ids=BAD)
def test_malformed(tmp_path, lines):
    path = tmp_path / "one.csv"
    refused = _refused(path, write_repair(path, lines))
    assert refused.code == "malformed" and refused.lines
    assert "S1" not in str(refused)


def test_another_header_is_malformed(tmp_path):
    path = tmp_path / "one.csv"
    path.write_text(",".join(COLUMNS[:-1]) + "\n")
    assert _refused(path, hashlib.sha256(path.read_bytes()).hexdigest()).code == "malformed"
