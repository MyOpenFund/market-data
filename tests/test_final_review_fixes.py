"""Final-review fixes of PR B (chantier 6): each test failed before its fix."""

from __future__ import annotations

import io
import zipfile
from dataclasses import replace
from datetime import UTC, date, datetime

import pyarrow as pa
import pytest
from open_data_store.contracts.standard.market import (
    CATALOG_MEMBERS,
    CORPORATE_ACTIONS,
    INDEX_SNAPSHOTS,
    INSTRUMENT_IDENTIFIERS,
    INSTRUMENT_PROFILES,
    PRICES,
)
from open_data_store.market.returns import RESOLVED_ACTIONS_SCHEMA, RESOLVED_PRICES_SCHEMA

from market_data.daily import _steps
from market_data.daily.config import DailyConfig
from market_data.daily.verdict import catalog_guard, quality_issues
from market_data.etf_catalog import load_catalog
from market_data.resolve.sec_funds import NCEN_SCHEMA, merge_ncen, parse_ncen

LIVE = "fake_live"
KNOWN = datetime(2026, 11, 1, tzinfo=UTC)
AS_OF = datetime(2026, 12, 18, 12, tzinfo=UTC)
A = "mof:" + "a" * 32
D1, D3 = date(2026, 12, 15), date(2026, 12, 17)
_STAMP = dict(known_at=KNOWN, known_at_kind="collected", known_at_basis="load_time",
              source_doc_id=None)  # fmt: skip


# --- C1: a store whose prices table predates prices 1.1.0 ---------------------------------------


def test_conform_fills_missing_nullable_columns():
    old = PRICES.schema.empty_table().drop_columns(["volume_basis"])
    got = _steps.conform_to_contract(old, PRICES)
    assert got.schema.equals(PRICES.schema)


def test_conform_refuses_missing_required_column():
    old = PRICES.schema.empty_table().drop_columns(["close"])
    with pytest.raises(ValueError, match="close"):
        _steps.conform_to_contract(old, PRICES)


# --- C2: several N-CEN quarters --------------------------------------------------------------


def _ncen_row(series, acc, period, filed):
    return dict(series_id=series, fund_name="F", lei=None, is_etf=True, is_index=True,
                is_multi_inverse_index=False, relies_18f4_leverage=False, accession=acc,
                filing_date=filed, report_period=period)  # fmt: skip


def test_merge_ncen_keeps_each_series_latest_period():
    q1 = pa.Table.from_pylist([_ncen_row("S1", "a1", date(2025, 12, 31), date(2026, 2, 1))],
                              schema=NCEN_SCHEMA)  # fmt: skip
    q2 = pa.Table.from_pylist([_ncen_row("S2", "a2", date(2025, 6, 30), date(2025, 8, 1)),
                               _ncen_row("S1", "a0", date(2024, 12, 31), date(2026, 3, 1))],
                              schema=NCEN_SCHEMA)  # fmt: skip
    got = {r["series_id"]: r["accession"] for r in merge_ncen([q1, q2]).to_pylist()}
    assert got == {"S1": "a1", "S2": "a2"}


def test_parse_ncen_carries_report_period():
    cols = ["ACCESSION_NUMBER", "SERIES_ID", "FUND_NAME", "LEI", "IS_ETF", "IS_INDEX",
            "IS_MULTI_INVERSE_INDEX", "IS_RELYON_RULE_18F_4C2"]  # fmt: skip
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("FUND_REPORTED_INFO.tsv", "\t".join(cols) + "\nA1\tS1\tF\t\tY\tY\tN\tN\n")
        z.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\tCIK\tFILING_DATE\tREPORT_ENDING_PERIOD\n"
                                     "A1\t1\t2026-02-01\t2025-12-31\n")  # fmt: skip
    assert parse_ncen(buf.getvalue()).to_pylist()[0]["report_period"] == date(2025, 12, 31)


def test_cli_default_reads_several_quarters():
    from market_data.cli import _latest_quarters

    assert _latest_quarters(date(2026, 12, 20), 5) == ["2026q3", "2026q2", "2026q1", "2025q4",
                                                       "2025q3"]  # fmt: skip


# --- I1: no history-file source --------------------------------------------------------------


def test_quality_issues_without_junction_pairs():
    p = pa.Table.from_pylist([dict(instrument_id=A, session_date=D1, close=1.0, volume=1,
                                   currency="USD", source_code=LIVE)],
                             schema=RESOLVED_PRICES_SCHEMA)  # fmt: skip
    got = quality_issues(p, RESOLVED_ACTIONS_SCHEMA.empty_table(), {A}, jump_threshold=0.5,
                         junction_max_gap=0.25, junction_sources=[])  # fmt: skip
    assert got.num_rows == 0


# --- I2: a rename is not an exit -------------------------------------------------------------


def _ids(*rows):
    return pa.Table.from_pylist(
        [dict(instrument_id=i, id_value=v, valid_date=f, valid_to=t, source_code=LIVE,
              id_scheme="source_symbol", link_reason=None, **_STAMP) for i, v, f, t in rows],
        schema=INSTRUMENT_IDENTIFIERS.schema)  # fmt: skip


def test_rename_is_not_an_exit():
    ids = _ids((A, f"{LIVE}:OLD", date(2000, 1, 3), date(2026, 12, 15)),
               (A, f"{LIVE}:NEW", date(2026, 12, 15), None))  # fmt: skip
    active = {"OTHER": {"BBG000SYNX01"}}  # a list that says nothing of the instrument
    assert _steps.catalog_exits(ids, {"OLD": date(2026, 12, 14)}, LIVE, active) == {}


# --- I3: removal from the catalogue -----------------------------------------------------------


def test_catalogue_removed_column():
    entries = load_catalog()
    assert all(e.removed is None for e in entries)


def test_profiles_write_removal():
    from market_data.profiles import build_profiles
    from market_data.resolve.sec_funds import SERIES_CLASS_SCHEMA

    gld = replace(next(e for e in load_catalog() if e.ticker == "GLD"), removed=date(2027, 1, 4))
    ids = pa.Table.from_pylist(
        [dict(instrument_id=A, id_scheme="composite_figi", id_value=gld.composite_figi,
              valid_to=None, link_reason=None, valid_date=date(2026, 12, 2), source_code=LIVE,
              **_STAMP)], schema=INSTRUMENT_IDENTIFIERS.schema)  # fmt: skip
    b = build_profiles([gld], identifiers=ids, ncen=NCEN_SCHEMA.empty_table(),
                       series_classes=SERIES_CLASS_SCHEMA.empty_table(),
                       company_ciks={"GLD": "0000000001"},
                       forms_by_cik={"0000000001": {"10-K"}},
                       figi_types={gld.composite_figi: "ETP"}, first_sessions={},
                       load_time=datetime(2027, 1, 5, tzinfo=UTC))  # fmt: skip
    assert b.members["valid_to"].to_pylist() == [date(2027, 1, 4)]


# --- I4: members without inception, and unpublished catalogue entries --------------------------


def _view(members, profiles, identifiers, prices):
    inputs = _steps.Inputs(prices=prices, actions=CORPORATE_ACTIONS.schema.empty_table(),
                           snapshots=INDEX_SNAPSHOTS.schema.empty_table(), identifiers=identifiers,
                           profiles=profiles, catalog_members=members)  # fmt: skip
    return _steps.StoreView(published={}, inputs=inputs, fingerprints=None, window=(D1, D3))


def test_member_without_inception_anchored_by_window_price():
    members = pa.Table.from_pylist(
        [dict(catalog_code="mof_etf_v1", instrument_id=A, valid_to=None,
              valid_date=date(2026, 11, 1), source_code="mof_catalog", **_STAMP)],
        schema=CATALOG_MEMBERS.schema)  # fmt: skip
    profiles = pa.Table.from_pylist(
        [dict(instrument_id=A, instrument_type="etf", status="active", inception_date=None,
              valid_date=date(2026, 11, 1), source_code="mof_catalog", **_STAMP)],
        schema=INSTRUMENT_PROFILES.schema)  # fmt: skip
    ids = _ids((A, f"{LIVE}:GLD", date(2000, 1, 3), None))
    prices = pa.Table.from_pylist(
        [dict(source_symbol="GLD", open=None, high=None, low=None, close=10.0, volume=1,
              currency="USD", price_basis="raw", known_at_basis="session_close", valid_date=D1,
              known_at=datetime(2026, 12, 15, 21, tzinfo=UTC), known_at_kind="published",
              source_code=LIVE, source_doc_id=None, volume_basis=None)],
        schema=PRICES.schema)  # fmt: skip
    config = DailyConfig.from_env({"MOF_DAILY_VERDICT_UNIVERSE": "catalog"})
    got = _steps.members(_view(members, profiles, ids, prices), config, as_of=AS_OF,
                         snapshot_precedence=(), daily_code=LIVE)  # fmt: skip
    assert got["instrument_id"].to_pylist() == [A]


def test_catalog_guard_flags_unpublished_entries():
    members = pa.table({"instrument_id": [A], "index_code": ["mof_etf_v1"],
                        "valid_from": [date(2004, 1, 2)], "valid_to": [None]},
                       schema=pa.schema([("instrument_id", pa.string()),
                                         ("index_code", pa.string()),
                                         ("valid_from", pa.date32()),
                                         ("valid_to", pa.date32())]))  # fmt: skip
    assert catalog_guard(members, ("mof_etf_v1",), [D1], expected={"mof_etf_v1": 1}) == []
    assert catalog_guard(members, ("mof_etf_v1",), [D1], expected={"mof_etf_v1": 2}) == [
        "catalog_incomplete"
    ]
