"""volume_exact: the volume as the source sent it, next to the rounded integer volume
(open-data-store ``prices`` 1.2.0). Under an open-data-store whose ``prices`` is 1.1.0 nothing
changes: no column, no extra row. The 1.2.0 contract is the installed one when it has the
column, else ``PRICES`` with the column appended (what open-data-store#37 ships)."""

import dataclasses
from datetime import UTC, datetime

import pyarrow as pa
import pytest
from open_data_store.contracts.base import Column
from open_data_store.contracts.standard.market import PRICES
from test_build import FakeAdapter, arc, bar, put, utc  # noqa: F401 (arc is a fixture)
from test_file_adapter import csv_export, edit_csv, fh, history  # noqa: F401 (fh: a fixture)
from test_massive import DAY as M_DAY
from test_massive import fixture as m_fixture
from test_massive import make as m_make
from test_massive import result as m_result
from test_tiingo import make as t_make
from test_tiingo import result as t_result
from test_tiingo import row as t_row

from market_data import api, build
from market_data.adapters import file as file_adapter
from market_data.adapters.base import RAW_PRICE_SCHEMA, FetchResult
from market_data.build import build_prices

HAS_EXACT = "volume_exact" in PRICES.schema.names
PRICES_1_1 = (
    dataclasses.replace(PRICES, version="1.1.0", columns=PRICES.columns[:-1], checks=())
    if HAS_EXACT
    else PRICES
)
PRICES_1_2 = (
    PRICES
    if HAS_EXACT
    else dataclasses.replace(
        PRICES,
        version="1.2.0",
        columns=(*PRICES.columns, Column("volume_exact", pa.float64(), doc="as sent")),
    )
)


@pytest.fixture(params=["1.1.0", "1.2.0"])
def contract(request, monkeypatch):
    """Run under each ``prices`` version, whatever open-data-store is installed."""
    c = PRICES_1_1 if request.param == "1.1.0" else PRICES_1_2
    for module in (build, file_adapter, api):
        monkeypatch.setattr(module, "PRICES", c)
    return c


def test_raw_schema_carries_the_exact_volume():
    f = RAW_PRICE_SCHEMA.field("volume_exact")
    assert f.type == pa.float64() and f.nullable
    assert RAW_PRICE_SCHEMA.names[-1] == "volume_exact"


@pytest.mark.parametrize(
    ("sent", "volume", "exact"),
    [(1500.6, 1501, 1500.6), (2.5, 2, 2.5), (1500, 1500, 1500.0), (0, 0, 0.0)],
)
def test_massive_keeps_the_volume_as_sent(sent, volume, exact):
    body = m_fixture("grouped_daily.json")
    body["results"][1]["v"] = sent
    t = m_make().parse(m_result("prices", body, frm=M_DAY, to=M_DAY))
    assert t["volume"].to_pylist()[1] == volume
    assert t["volume_exact"].to_pylist()[1] == exact


def test_massive_without_a_volume_has_no_exact_volume():
    body = m_fixture("grouped_daily.json")
    body["results"][1].pop("v", None)
    t = m_make().parse(m_result("prices", body, frm=M_DAY, to=M_DAY))
    assert t["volume"].to_pylist()[1] is None and t["volume_exact"].to_pylist()[1] is None


def test_floor_rule_keeps_the_exact_volume():
    body = m_fixture("grouped_daily.json")
    body["results"][1]["v"] = 1500.9
    t = m_make(volume_rounding="floor").parse(m_result("prices", body, frm=M_DAY, to=M_DAY))
    assert (t["volume"].to_pylist()[1], t["volume_exact"].to_pylist()[1]) == (1500, 1500.9)


@pytest.mark.parametrize(("sent", "volume", "exact"), [(100.6, 101, 100.6), (100, 100, 100.0)])
def test_tiingo_keeps_the_volume_as_sent(sent, volume, exact):
    t = t_make().parse(t_result([t_row("2026-11-20", volume=sent)]))
    assert t["volume"].to_pylist() == [volume]
    assert t["volume_exact"].to_pylist() == [exact]


def test_tiingo_without_a_volume_has_no_exact_volume():
    t = t_make().parse(t_result([t_row("2026-11-20", volume=None)]))
    assert t["volume_exact"].to_pylist() == [None]


class _OldAdapter(FakeAdapter):
    """A third-party adapter written before volume_exact: its parse has no such column."""

    def parse(self, result: FetchResult) -> pa.Table:
        table = super().parse(result)
        return table.drop_columns([c for c in ("volume_exact",) if c in table.column_names])


def test_an_adapter_without_the_column_still_builds(arc, contract):  # noqa: F811
    put(arc, [bar("AAA", "2026-01-05", 10.0, volume=100)], utc(2026, 1, 6, 2))
    res = build_prices(arc, _OldAdapter(), ["AAA"])
    assert res.table.schema.equals(contract.schema)
    if contract is PRICES_1_2:
        assert res.table["volume_exact"].to_pylist() == [None]


def test_build_writes_the_exact_volume_under_1_2_only(arc, contract):  # noqa: F811
    put(arc, [bar("AAA", "2026-01-05", 10.0, volume=100, volume_exact=100.4)], utc(2026, 1, 6, 2))
    res = build_prices(arc, FakeAdapter(), ["AAA"])
    assert res.table.schema.equals(contract.schema)
    if contract is PRICES_1_2:
        assert res.table["volume_exact"].to_pylist() == [100.4]
    else:
        assert "volume_exact" not in res.table.column_names


def test_exact_volume_alone_is_never_a_revision(arc, contract):  # noqa: F811
    # decimals that jitter while the rounded volume stays: one row, the first sighting's value
    for i, exact in enumerate((100.4, 100.2, 100.4, 100.2)):
        bar_ = bar("AAA", "2026-01-05", 10.0, volume=100, volume_exact=exact)
        put(arc, [bar_], utc(2026, 1, 6 + i, 2))
    rows = build_prices(arc, FakeAdapter(), ["AAA"]).table.to_pylist()
    assert len(rows) == 1
    if contract is PRICES_1_2:
        assert rows[0]["volume_exact"] == 100.4


def test_exact_volume_follows_a_real_revision(arc, contract):  # noqa: F811
    put(arc, [bar("AAA", "2026-01-05", 10.0, volume=100, volume_exact=100.4)], utc(2026, 1, 6, 2))
    fix = utc(2026, 1, 7, 2)
    put(arc, [bar("AAA", "2026-01-05", 10.0, volume=120, volume_exact=120.3)], fix)
    rows = build_prices(arc, FakeAdapter(), ["AAA"]).table.to_pylist()
    assert [r["known_at"] for r in rows] == [utc(2026, 1, 5, 21), fix]
    if contract is PRICES_1_2:
        assert [r["volume_exact"] for r in rows] == [100.4, 120.3]


def test_same_fetch_time_differing_only_in_decimals_is_no_conflict(arc, contract):  # noqa: F811
    at = utc(2026, 1, 6, 2)
    put(arc, [bar("AAA", "2026-01-05", 10.0, volume=100, volume_exact=100.4)], at, symbol="*")
    put(arc, [bar("AAA", "2026-01-05", 10.0, volume=100, volume_exact=100.2)], at, symbol="AAA")
    rows = build_prices(arc, FakeAdapter(), ["AAA"]).table.to_pylist()
    assert len(rows) == 1  # was a ValueError ("conflicting values ... at one fetch time")
    if contract is PRICES_1_2:
        assert rows[0]["volume_exact"] in (100.4, 100.2)
        again = build_prices(arc, FakeAdapter(), ["AAA"]).table.to_pylist()
        assert again == rows  # the archive order decides, the same each run


def test_massive_duplicate_bars_differing_only_in_decimals_are_one_row():
    body = m_fixture("grouped_daily.json")
    twin = dict(body["results"][1])
    body["results"][1]["v"], twin["v"] = 1500.4, 1500.2
    body["results"].append(twin)
    report = m_make().parse_report(m_result("prices", body, frm=M_DAY, to=M_DAY))
    t = report.table
    assert t["source_symbol"].to_pylist() == ["AAA", "BBB"]  # kept, as before volume_exact
    assert (t["volume"].to_pylist()[1], t["volume_exact"].to_pylist()[1]) == (1500, 1500.4)


def test_tiingo_duplicate_records_differing_only_in_decimals_are_one_row():
    rows = [t_row("2026-11-20", volume=100.4), t_row("2026-11-20", volume=100.2)]
    t = t_make().parse(t_result(rows))
    assert t["volume"].to_pylist() == [100]
    assert t["volume_exact"].to_pylist() == [100.4]


def test_history_file_gives_its_integer_volume_as_exact(fh, contract):  # noqa: F811
    t = fh.prices()
    assert t.schema.equals(contract.schema)
    if contract is PRICES_1_2:
        vol, exact = t["volume"].to_pylist(), t["volume_exact"].to_pylist()
        assert exact == [None if v is None else float(v) for v in vol]
        assert any(v is not None for v in vol)


def test_history_file_negative_volume_gives_no_exact_volume(tmp_path, contract):
    path = csv_export(tmp_path)
    edit_csv(path, "prices_daily.csv", "2020-01-30,100.0,1000,", "2020-01-30,100.0,-5,")
    t = history(path).prices()
    assert t.schema.equals(contract.schema)
    if contract is PRICES_1_2:
        got = {(r["valid_date"].isoformat(), r["volume"]): r["volume_exact"] for r in t.to_pylist()}
        assert got[("2020-01-30", -5)] is None
        assert all(e is None or e >= 0 for e in got.values())


def test_history_file_volume_past_2_53_is_the_nearest_float(tmp_path, contract):
    path = csv_export(tmp_path)
    big = 2**53 + 1
    edit_csv(path, "prices_daily.csv", "2020-01-30,100.0,1000,", f"2020-01-30,100.0,{big},")
    t = history(path).prices()
    if contract is PRICES_1_2:
        # the export reads volumes as floats first: the row holds 2**53, and the cast never fails
        (row,) = [r for r in t.to_pylist() if r["volume"] == 2**53]
        assert row["volume_exact"] == float(2**53)


class _Store:
    """A store whose published prices predate volume_exact (published under 1.1.0)."""

    def __init__(self, table: pa.Table) -> None:
        self.table = table

    def is_published(self, name: str) -> bool:
        return True

    def read_asof(self, name, at, filters=None) -> pa.Table:
        return self.table


def test_reading_a_store_published_before_the_column(contract):
    old = PRICES_1_1.schema.empty_table()
    got = api._read(_Store(old), contract, datetime(2026, 12, 1, tzinfo=UTC))
    assert got.schema.equals(contract.schema)


def test_reading_a_store_without_a_required_column_is_a_clear_error():
    old = PRICES_1_1.schema.empty_table().drop_columns(["close"])
    with pytest.raises(ValueError, match="close"):
        api._read(_Store(old), PRICES_1_2, datetime(2026, 12, 1, tzinfo=UTC))


@pytest.mark.parametrize("stated", [-1.0, float("nan"), float("inf"), float("-inf")])
def test_an_impossible_exact_volume_from_an_adapter_becomes_null(arc, contract, stated):  # noqa: F811
    # a third-party adapter's value the store's volume_exact_range would refuse, batch and all
    put(
        arc,
        [
            bar("AAA", "2026-01-05", 10.0, volume=100, volume_exact=stated),
            bar("BBB", "2026-01-05", 20.0, volume=200, volume_exact=200.5),
            bar("CCC", "2026-01-05", 30.0, volume=300, volume_exact=None),
            bar("DDD", "2026-01-05", 40.0, volume=400, volume_exact=1e30),
        ],
        utc(2026, 1, 6, 2),
    )
    res = build_prices(arc, FakeAdapter(), ["AAA", "BBB", "CCC", "DDD"])
    assert sorted(res.table["source_symbol"].to_pylist()) == ["AAA", "BBB", "CCC", "DDD"]
    assert sorted(res.table["volume"].to_pylist()) == [100, 200, 300, 400]
    if contract is PRICES_1_2:
        by = dict(
            zip(
                res.table["source_symbol"].to_pylist(),
                res.table["volume_exact"].to_pylist(),
                strict=True,
            )
        )
        assert by == {"AAA": None, "BBB": 200.5, "CCC": None, "DDD": 1e30}
