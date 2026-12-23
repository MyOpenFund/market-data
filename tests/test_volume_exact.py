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
from test_file_adapter import fh  # noqa: F401 (a fixture)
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


def test_a_revision_of_the_exact_volume_alone(arc, contract):  # noqa: F811
    # same rounded volume, another exact one: a correction under 1.2.0, nothing under 1.1.0
    put(arc, [bar("AAA", "2026-01-05", 10.0, volume=100, volume_exact=100.4)], utc(2026, 1, 6, 2))
    fix = utc(2026, 1, 7, 2)
    put(arc, [bar("AAA", "2026-01-05", 10.0, volume=100, volume_exact=100.2)], fix)
    rows = build_prices(arc, FakeAdapter(), ["AAA"]).table.to_pylist()
    if contract is PRICES_1_2:
        assert [(r["known_at"], r["volume_exact"]) for r in rows] == [
            (utc(2026, 1, 5, 21), 100.4),
            (fix, 100.2),
        ]
    else:
        assert len(rows) == 1


def test_history_file_gives_its_integer_volume_as_exact(fh, contract):  # noqa: F811
    t = fh.prices()
    assert t.schema.equals(contract.schema)
    if contract is PRICES_1_2:
        vol, exact = t["volume"].to_pylist(), t["volume_exact"].to_pylist()
        assert exact == [None if v is None else float(v) for v in vol]
        assert any(v is not None for v in vol)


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
