from dataclasses import replace
from datetime import UTC, date, datetime

import numpy as np
import pytest
from repair_rows import (
    CODE,
    ONE,
    TWO,
    action,
    actions,
    identifiers,
    mapped,
    price,
    prices,
    weekdays,
)  # fmt: skip

from market_data.repair.apply import plan_repair
from market_data.repair.file import RepairLine, RepairRefused

NOW = datetime(2026, 12, 1, 9, 30, tzinfo=UTC)
D = weekdays(date(2026, 10, 5), 5)
STORED = [price(d, 10.0 + i, volume_basis="regular_session") for i, d in enumerate(D)]


def line(i=0, old=None, new=5.0, **over):
    base = RepairLine(
        "set", "prices", CODE, "S1", ONE, D[i], None, None, "close",
        10.0 + i if old is None else old, new, "made up",
    )  # fmt: skip
    return replace(base, **over)


def _code(lines, stored=STORED, ids=None, now=NOW):
    with pytest.raises(RepairRefused) as exc:
        plan_repair(lines, prices(stored), identifiers(ids), now)
    return exc.value.code, [n for n, _ in exc.value.lines]


def test_only_the_changed_field_and_when_it_was_known_move():
    out = plan_repair([line(1), line(3)], prices(STORED), identifiers(), NOW).to_pylist()
    want = [
        {**STORED[i], "close": 5.0, "known_at": NOW, "known_at_kind": "collected",
         "known_at_basis": "load_time"}
        for i in (1, 3)
    ]  # fmt: skip
    assert out == want


def test_one_old_value_that_no_longer_matches_refuses_everything():
    assert _code([line(0), line(1, old=11.5), line(2)]) == ("old_value_mismatch", [3])


def test_the_old_value_is_compared_to_the_last_bit():
    stored = [price(D[0], 0.1 + 0.2)]
    assert _code([line(0, old=0.3)], stored) == ("old_value_mismatch", [2])
    assert float(np.nextafter(10.0, 11.0)) != 10.0
    assert _code([line(0, old=float(np.nextafter(10.0, 11.0)))])[0] == "old_value_mismatch"


def test_a_repair_already_in_the_store():
    assert _code([line(0, old=20.0, new=10.0), line(1, old=22.0, new=11.0)])[0] == (
        "already_repaired"
    )


def test_a_repair_half_in_the_store_is_refused():
    assert _code([line(0, old=20.0, new=10.0), line(1)]) == ("old_value_mismatch", [2])


def test_an_ordinary_row_mixed_in_is_refused():
    assert _code([line(0), line(0, valid_date=date(2026, 10, 30))]) == ("row_missing", [3])


def test_the_series_must_be_this_instrument_that_day():
    assert _code([line(0, instrument_id=TWO)])[0] == "instrument_mismatch"
    assert _code([line(0)], ids=[mapped(TWO)])[0] == "instrument_mismatch"
    moved = [mapped(ONE, end=D[2]), mapped(TWO, start=D[2])]
    assert _code([line(1), line(3)], ids=moved) == ("instrument_mismatch", [3])


def test_a_series_of_two_instruments_at_once_is_a_refusal_not_an_error():
    assert _code([line(0)], ids=[mapped(ONE), mapped(TWO)])[0] == "instrument_mismatch"


def test_never_dated_before_what_it_replaces():
    assert _code([line(0)], [price(D[0], 10.0, known_at=NOW)])[0] == "known_at_not_later"


def test_a_row_that_no_longer_agrees_with_itself():
    stored = [price(D[0], 10.0, open=10.0, high=11.0, low=9.0)]
    assert _code([line(0, new=5.0)], stored) == ("inconsistent_row", [2])
    whole = [
        line(0, old=v, new=v / 2, field=f)
        for f, v in (("open", 10.0), ("high", 11.0), ("low", 9.0), ("close", 10.0))
    ]
    assert plan_repair(whole, prices(stored), identifiers(), NOW)["low"].to_pylist() == [4.5]


def _split(new, name):
    return line(
        0, new=new, change="add", table="corporate_actions", action_type="split", action_seq=0,
        field=name, old_value=None,
    )  # fmt: skip


def test_an_added_split():
    lines = [_split(1.0, "ratio_old"), _split(1.5, "ratio_new")]
    (row,) = plan_repair(lines, actions(), identifiers(), NOW).to_pylist()
    assert row == {
        **dict.fromkeys(row), "source_symbol": "S1", "source_code": CODE, "valid_date": D[0],
        "action_type": "split", "action_seq": 0, "ratio_old": 1.0, "ratio_new": 1.5,
        "known_at": NOW, "known_at_kind": "collected", "known_at_basis": "load_time",
    }  # fmt: skip
    for ratio, code in ((3.0, "row_exists"), (1.5, "already_repaired")):
        there = actions([action(D[0], "split", ratio_old=1.0, ratio_new=ratio)])
        with pytest.raises(RepairRefused, match=code):
            plan_repair(lines, there, identifiers(), NOW)


def test_an_amount_and_a_basis():
    given = {"amount": 0.5, "currency": "USD", "per_share_basis": "new_share"}
    stored = actions([action(D[0], "cash_dividend_regular", action_seq=s, **given) for s in (0, 1)])
    one = line(0, old=0.5, new=1.0, table="corporate_actions", field="amount", action_seq=1,
               action_type="cash_dividend_regular")  # fmt: skip
    basis = replace(one, field="per_share_basis", old_value="new_share", new_value="old_share")
    (row,) = plan_repair([one, basis], stored, identifiers(), NOW).to_pylist()
    assert (row["action_seq"], row["amount"], row["per_share_basis"]) == (1, 1.0, "old_share")


def test_a_spin_off_value_filled_then_emptied():
    """An empty value is compared like any other; the swapped file gives the first row back."""
    first = action(D[0], "spin_off", action_seq=1, ratio_old=7.0, ratio_new=1.0)
    amount = line(0, new=2.5, table="corporate_actions", action_type="spin_off", action_seq=1,
                  field="amount", old_value=None)  # fmt: skip
    fill = [amount, replace(amount, field="currency", new_value="USD")]
    filled = plan_repair(fill, actions([first]), identifiers(), NOW)
    known = {"known_at": NOW, "known_at_kind": "collected", "known_at_basis": "load_time"}
    assert filled.to_pylist() == [{**first, **known, "amount": 2.5, "currency": "USD"}]
    undo = [replace(x, old_value=x.new_value, new_value=x.old_value) for x in fill]
    later = NOW.replace(hour=10)
    (row,) = plan_repair(undo, filled, identifiers(), later).to_pylist()
    assert row == {**first, **known, "known_at": later}
    for lines, held in ((fill, 1.0), (undo, 3.0)):
        with pytest.raises(RepairRefused, match="old_value_mismatch"):
            plan_repair(lines, actions([{**first, "amount": held}]), identifiers(), later)
