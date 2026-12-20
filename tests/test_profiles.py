"""build_profiles: instrument_profiles and catalog_members from the catalogue (chantier 6)."""

from dataclasses import replace
from datetime import UTC, date, datetime

import pyarrow as pa
import pytest
from open_data_store.contracts.rules import conform
from open_data_store.contracts.standard.market import (
    CATALOG_MEMBERS,
    INSTRUMENT_IDENTIFIERS,
    INSTRUMENT_PROFILES,
)

from market_data.etf_catalog import CatalogEntry
from market_data.profiles import ProfileBuild, build_profiles
from market_data.resolve.sec_funds import NCEN_SCHEMA, SERIES_CLASS_SCHEMA

LOAD = datetime(2026, 12, 20, 12, tzinfo=UTC)
TLT_ID, GLD_ID, SPY_ID = ("mof:" + c * 32 for c in "abc")
TLT_FIGI, GLD_FIGI, SPY_FIGI = "BBG000BJKYW3", "BBG000CRF6Q8", "BBG000BDTBL9"


def _entry(ticker, figi, legal_form, **kw):
    base = dict(ticker=ticker, composite_figi=figi, exposure_group="g", asset_class="equity",
                region="us", legal_form=legal_form, issuer_name="I", benchmark_name=None,
                futures_based=False, added=date(2026, 12, 20))  # fmt: skip
    return CatalogEntry(**{**base, **kw})


TLT = _entry("TLT", TLT_FIGI, "open_end_fund", asset_class="fixed_income")
GLD = _entry("GLD", GLD_FIGI, "grantor_trust", asset_class="commodity")
SPY = _entry("SPY", SPY_FIGI, "uit")


def _identifiers(*pairs):
    rows = [
        dict(
            instrument_id=i,
            id_scheme="composite_figi",
            id_value=f,
            valid_to=None,
            link_reason=None,
            known_at_basis="load_time",
            valid_date=date(2026, 12, 2),
            known_at=datetime(2026, 12, 2, tzinfo=UTC),
            known_at_kind="collected",
            source_code="massive",
            source_doc_id=None,
        )  # fmt: skip
        for i, f in pairs
    ]
    return pa.Table.from_pylist(rows, schema=INSTRUMENT_IDENTIFIERS.schema)


def _ncen(**over):
    row = dict(series_id="S000004310", fund_name="TLT", lei="549300TLTLEI00000001", is_etf=True,
               is_index=True, is_multi_inverse_index=False, relies_18f4_leverage=False,
               accession="a1", filing_date=date(2026, 8, 1))  # fmt: skip
    row.update(over)
    return pa.Table.from_pylist([row], schema=NCEN_SCHEMA)


SERIES = pa.Table.from_pylist(
    [dict(cik="0001100663", series_id="S000004310", class_id="C000012080", ticker="TLT")],
    schema=SERIES_CLASS_SCHEMA,
)


def _build(entries=(TLT, GLD, SPY), **kw):
    args = dict(
        identifiers=_identifiers((TLT_ID, TLT_FIGI), (GLD_ID, GLD_FIGI), (SPY_ID, SPY_FIGI)),
        ncen=_ncen(),
        series_classes=SERIES,
        company_ciks={"GLD": "0001222333", "SPY": "0000884394", "TLT": "0001100663"},
        forms_by_cik={"0001222333": {"10-K", "10-Q"}, "0000884394": {"N-CEN", "485BPOS"}},
        uit_ciks={"0000884394"},
        figi_types={TLT_FIGI: "ETP", GLD_FIGI: "ETP", SPY_FIGI: "ETP"},
        first_sessions={TLT_ID: date(2002, 7, 26), GLD_ID: date(2004, 11, 18)},
        load_time=LOAD,
    )
    args.update(kw)
    return build_profiles(list(entries), **args)


def _reasons(build):
    return {(r["ticker"], r["reason"]) for r in build.conflicts.to_pylist()}


def test_open_end_fund_profile():
    b = _build()
    assert isinstance(b, ProfileBuild)
    p = {r["instrument_id"]: r for r in b.profiles.to_pylist()}[TLT_ID]
    assert (p["instrument_type"], p["status"], p["leverage_factor"]) == ("etf", "active", 1.0)
    assert p["legal_form"] == "open_end_fund" and p["asset_class"] == "fixed_income"
    assert p["is_index_fund"] is True and p["issuer_lei"] == "549300TLTLEI00000001"
    assert p["source_code"] == "mof_catalog" and p["known_at"] == LOAD
    assert p["evidence"] == "n_cen:a1;openfigi:ETP"


def test_trust_confirmed_by_10k_not_ncen():
    p = {r["instrument_id"]: r for r in _build().profiles.to_pylist()}[GLD_ID]
    assert p["legal_form"] == "grantor_trust" and p["evidence"] == "edgar:10-K;openfigi:ETP"


def test_uit_confirmed_by_ncen_filer():
    p = {r["instrument_id"]: r for r in _build().profiles.to_pylist()}[SPY_ID]
    assert p["evidence"] == "n_cen:uit;openfigi:ETP"


def test_unmapped_ticker_conflict():
    b = _build(identifiers=_identifiers((GLD_ID, GLD_FIGI), (SPY_ID, SPY_FIGI)))
    assert ("TLT", "unmapped_ticker") in _reasons(b)


def test_ambiguous_ticker_conflict():
    ids = _identifiers((TLT_ID, TLT_FIGI), ("mof:" + "d" * 32, TLT_FIGI), (GLD_ID, GLD_FIGI),
                       (SPY_ID, SPY_FIGI))  # fmt: skip
    assert ("TLT", "ambiguous_ticker") in _reasons(_build(identifiers=ids))


@pytest.mark.parametrize(
    ("over", "reason"),
    [
        (dict(relies_18f4_leverage=True), "ncen_leveraged"),
        (dict(is_multi_inverse_index=True), "ncen_inverse"),
        (dict(is_etf=False), "ncen_not_etf"),
        (dict(series_id="S999"), "ncen_missing"),
    ],
)
def test_ncen_conflicts(over, reason):
    assert ("TLT", reason) in _reasons(_build(ncen=_ncen(**over)))


def test_trust_with_ncen_is_a_conflict():
    b = _build(forms_by_cik={"0001222333": {"10-K", "N-CEN"}, "0000884394": {"N-CEN"}})
    assert ("GLD", "edgar_form_mismatch") in _reasons(b)


def test_missing_cik_conflict():
    b = _build(company_ciks={"SPY": "0000884394"})
    assert ("GLD", "cik_missing") in _reasons(b)


def test_figi_not_etp_conflict():
    b = _build(figi_types={TLT_FIGI: "Common Stock", GLD_FIGI: "ETP", SPY_FIGI: "ETP"})
    assert ("TLT", "figi_not_etp") in _reasons(b)


def test_conflict_yields_no_rows():
    b = _build(ncen=_ncen(relies_18f4_leverage=True))
    assert TLT_ID not in b.profiles["instrument_id"].to_pylist()
    assert TLT_ID not in b.members["instrument_id"].to_pylist()
    assert TLT_ID not in b.identifiers["instrument_id"].to_pylist()
    assert b.profiles.num_rows == 2 and b.members.num_rows == 2


def test_identifier_rows_for_series_class_lei():
    rows = [r for r in _build().identifiers.to_pylist() if r["instrument_id"] == TLT_ID]
    got = {(r["id_scheme"], r["id_value"]) for r in rows}
    assert got == {("sec_series_id", "S000004310"), ("sec_class_id", "C000012080"),
                   ("lei", "549300TLTLEI00000001")}  # fmt: skip
    assert {r["source_code"] for r in rows} == {"sec"}


def test_inception_from_first_session():
    p = {r["instrument_id"]: r for r in _build().profiles.to_pylist()}
    assert p[TLT_ID]["inception_date"] == date(2002, 7, 26)
    assert p[TLT_ID]["inception_basis"] == "derived_first_price"
    assert p[TLT_ID]["valid_date"] == date(2026, 12, 20)  # the date added: stable key
    assert p[SPY_ID]["inception_date"] is None  # no price yet


def test_members_rows():
    m = {r["instrument_id"]: r for r in _build().members.to_pylist()}
    assert m[TLT_ID]["catalog_code"] == "mof_etf_v1"
    assert m[TLT_ID]["valid_date"] == date(2026, 12, 20) and m[TLT_ID]["valid_to"] is None


def test_rows_conform():
    b = _build(entries=(TLT, GLD, SPY, replace(SPY, ticker="SPY2", composite_figi="BBG000XXXXX1")))
    now = datetime(2026, 12, 21, tzinfo=UTC)
    assert conform(INSTRUMENT_PROFILES, b.profiles, now=now).num_rows == 3
    assert conform(CATALOG_MEMBERS, b.members, now=now).num_rows == 3
    assert conform(INSTRUMENT_IDENTIFIERS, b.identifiers, now=now).num_rows == 3


# --- review fixes (Fable, B1–B3) -----------------------------------------------------------------


def test_null_leverage_flag_is_a_conflict():  # review 3
    assert ("TLT", "ncen_flag_missing") in _reasons(_build(ncen=_ncen(relies_18f4_leverage=None)))


def test_duplicate_series_ticker_is_a_conflict():  # review 5
    dup = pa.concat_tables([SERIES, pa.Table.from_pylist(
        [dict(cik="0009999999", series_id="S000009999", class_id="C000099999", ticker="TLT")],
        schema=SERIES_CLASS_SCHEMA)])  # fmt: skip
    assert ("TLT", "series_ambiguous") in _reasons(_build(series_classes=dup))


def test_uit_needs_positive_uit_evidence():  # review 1
    b = _build(uit_ciks=set())
    assert ("SPY", "not_a_uit") in _reasons(b)
    assert SPY_ID in _build().profiles["instrument_id"].to_pylist()


def test_valid_dates_are_stable_across_runs():  # review 6
    later = datetime(2027, 3, 1, tzinfo=UTC)
    a, b = _build(), _build(load_time=later, first_sessions={})
    key = lambda t: {(r["instrument_id"], r["valid_date"]) for r in t.to_pylist()}  # noqa: E731
    assert key(a.profiles) == key(b.profiles)
    assert key(a.identifiers) == key(b.identifiers)
    assert {r["valid_date"] for r in a.profiles.to_pylist()} == {date(2026, 12, 20)}


def test_closed_figi_row_does_not_resolve():  # review: ruling untested
    ids = _identifiers((TLT_ID, TLT_FIGI), (GLD_ID, GLD_FIGI), (SPY_ID, SPY_FIGI))
    closed = ids.set_column(ids.schema.get_field_index("valid_to"), "valid_to",
                            pa.array([date(2026, 12, 3), None, None], pa.date32()))  # fmt: skip
    assert ("TLT", "unmapped_ticker") in _reasons(_build(identifiers=closed))
