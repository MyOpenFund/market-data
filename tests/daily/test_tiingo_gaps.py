import json
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
import pytest
from open_data_store.contracts.rules import conform
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS

from market_data.daily.tiingo_gaps import (
    TiingoRequest,
    plan_tiingo,
    symbols_left_this_month,
    tiingo_identifier_rows,
    tiingo_symbol,
)
from market_data.daily.verdict import CELLS_SCHEMA

D0 = date(2026, 11, 2)
NOW = datetime(2026, 12, 2, 5, 0, tzinfo=UTC)


def gaps(*rows: tuple) -> pa.Table:
    keys = ("instrument_id", "session", "cls", "ticker")
    return pa.Table.from_pylist(
        [dict(zip(keys, r, strict=True)) for r in rows], schema=CELLS_SCHEMA
    )


def plan(table, **kw):
    kw = {
        "already_absent": {},
        "symbols_left_this_month": 500,
        "reserve": 100,
        "max_symbols": 25,
    } | kw
    return plan_tiingo(table, **kw)


def test_tiingo_symbol():
    assert tiingo_symbol("BRK.B") == "BRK-B"
    assert tiingo_symbol("BF/B") == "BF-B"
    assert tiingo_symbol("AAPL") == "AAPL"
    assert tiingo_symbol("brk.b") == "BRK-B"


def test_plan_caps_and_orders():
    # 30 instruments, instrument i has its gap on day (29 - i): the later ids are the oldest
    rows = [(f"i{i:02d}", D0 + timedelta(days=29 - i), "missing", f"T{i:02d}") for i in range(30)]
    result = plan(gaps(*rows))
    assert [r.instrument_id for r in result.requests] == [f"i{i:02d}" for i in range(29, 4, -1)]
    assert result.skipped_budget == 5
    assert result.skipped_absent == 0


def test_plan_spans_min_max_and_unmapped_with_ticker_only():
    result = plan(
        gaps(
            ("a", D0 + timedelta(days=5), "missing", "A.B"),
            ("a", D0, "unmapped", "A.B"),
            ("a", D0 + timedelta(days=2), "missing", "A.B"),
            ("b", D0, "unmapped", None),
            ("c", D0, "excluded", "C"),
        )
    )
    assert result.requests == [TiingoRequest("a", "A-B", D0, D0 + timedelta(days=5))]


def test_plan_respects_reserve():
    rows = [(f"i{i:02d}", D0 + timedelta(days=i), "missing", f"T{i:02d}") for i in range(30)]
    assert len(plan(gaps(*rows), symbols_left_this_month=110).requests) == 10
    assert plan(gaps(*rows), symbols_left_this_month=100).requests == []
    assert plan(gaps(*rows), symbols_left_this_month=40).requests == []
    assert plan(gaps(*rows), symbols_left_this_month=40).skipped_budget == 30


def test_plan_skips_proved_absent():
    table = gaps(
        ("a", D0, "missing", "AAA"),
        ("a", D0 + timedelta(days=3), "missing", "AAA"),
        ("b", D0, "missing", "BBB"),
        ("c", D0, "missing", "CCC"),
    )
    absent = {"AAA": D0 + timedelta(days=3), "BBB": D0 - timedelta(days=1)}
    result = plan(table, already_absent=absent)
    assert [r.symbol for r in result.requests] == ["BBB", "CCC"]
    assert result.skipped_absent == 1
    # a proof that stops before the last gap session does not cover it
    short = plan(table, already_absent={"AAA": D0 + timedelta(days=2)})
    assert "AAA" in [r.symbol for r in short.requests]


def test_identifier_rows_contract_valid():
    reqs = [TiingoRequest("mof:1", "BRK-B", D0, D0 + timedelta(days=4))]
    table = tiingo_identifier_rows(reqs, NOW, "src_x")
    assert conform(INSTRUMENT_IDENTIFIERS, table, now=NOW + timedelta(hours=1)) is not None
    (row,) = table.to_pylist()
    assert row["id_scheme"] == "source_symbol"
    assert row["id_value"] == "src_x:BRK-B"
    assert row["source_code"] == "src_x"
    assert row["valid_date"] == D0
    assert row["valid_to"] == D0 + timedelta(days=5)
    assert row["link_reason"] is None
    assert tiingo_identifier_rows([], NOW, "src_x").num_rows == 0


def write_state(path, month, symbols):
    (path / "tiingo-quota.json").write_text(
        json.dumps({"version": 1, "requests": [], "month": month, "symbols": symbols})
    )


def test_symbols_left_reads_state_read_only(tmp_path):
    assert symbols_left_this_month(tmp_path, NOW) == 500  # no file
    assert symbols_left_this_month(None, NOW) == 500  # persistence off
    write_state(tmp_path, "2026-12", ["A", "B", "C"])
    before = (tmp_path / "tiingo-quota.json").read_bytes()
    assert symbols_left_this_month(tmp_path, NOW) == 497
    assert (tmp_path / "tiingo-quota.json").read_bytes() == before
    assert [p.name for p in tmp_path.iterdir()] == ["tiingo-quota.json"]
    write_state(tmp_path, "2026-11", ["A", "B", "C"])  # another month: nothing spent
    assert symbols_left_this_month(tmp_path, NOW) == 500
    (tmp_path / "tiingo-quota.json").write_text("not json")
    assert symbols_left_this_month(tmp_path, NOW) == 0  # unreadable: fail closed
    with pytest.raises(ValueError):
        symbols_left_this_month(tmp_path, datetime(2026, 12, 2))


def test_plan_one_symbol_one_instrument_per_dates():
    table = gaps(
        ("a", D0, "missing", "X.Y"),
        ("a", D0 + timedelta(days=2), "missing", "X.Y"),
        ("b", D0 + timedelta(days=1), "missing", "X.Y"),
        ("c", D0 + timedelta(days=10), "missing", "X.Y"),  # disjoint dates: fine
    )
    result = plan(table)
    assert [(r.instrument_id, r.symbol) for r in result.requests] == [("a", "X-Y"), ("c", "X-Y")]
    assert result.skipped_conflict == 1


def test_plan_splits_at_ticker_change_and_strips():
    table = gaps(
        ("a", D0, "missing", " OLD "),
        ("a", D0 + timedelta(days=1), "unmapped", "OLD"),
        ("a", D0 + timedelta(days=5), "missing", "NEW"),
        ("a", D0 + timedelta(days=6), "missing", "  "),
        ("b", D0, "missing", ""),
    )
    result = plan(table, already_absent={"NEW": D0 + timedelta(days=9)})
    assert result.requests == [TiingoRequest("a", "OLD", D0, D0 + timedelta(days=1))]
    assert result.skipped_absent == 1
    both = plan(table)
    assert [(r.symbol, r.start, r.end) for r in both.requests] == [
        ("OLD", D0, D0 + timedelta(days=1)),
        ("NEW", D0 + timedelta(days=5), D0 + timedelta(days=5)),
    ]
