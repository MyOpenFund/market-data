"""The public ETF catalogue mof_etf_v1 (chantier 6): 120 US-listed ETFs, public facts only."""

import re
from dataclasses import replace
from datetime import date

import pytest
from open_data_store.contracts.standard.market import ASSET_CLASSES, LEGAL_FORMS

from market_data.etf_catalog import CATALOG_CODE, CatalogEntry, load_catalog, validate_catalog

ALLOCATOR_12 = {"SPY", "VLU", "XLV", "XLE", "EEM", "MCHI", "IEF", "TLT", "UUP", "GLD", "DBC", "SHV"}
LEVERAGED_OR_INVERSE = {"SSO", "SDS", "TQQQ", "SQQQ", "UVXY", "SPXU", "TBT", "UPRO"}


@pytest.fixture(scope="module")
def entries():
    return load_catalog()


def test_catalog_code():
    assert CATALOG_CODE == "mof_etf_v1"


def test_catalog_has_120_unique_tickers(entries):
    assert len(entries) == 120
    assert len({e.ticker for e in entries}) == 120


def test_allocator_12_present(entries):
    assert ALLOCATOR_12 <= {e.ticker for e in entries}


def test_vocabularies(entries):
    for e in entries:
        assert e.asset_class in ASSET_CLASSES, e.ticker
        assert e.legal_form in LEGAL_FORMS, e.ticker
        assert e.exposure_group and re.fullmatch(r"[a-z0-9_]+", e.exposure_group), e.ticker


def test_composite_figi_format(entries):
    figis = [e.composite_figi for e in entries]
    assert all(re.fullmatch(r"BBG[0-9A-Z]{9}", f) for f in figis)
    assert len(set(figis)) == 120


def test_no_leverage_names(entries):
    assert not LEVERAGED_OR_INVERSE & {e.ticker for e in entries}


def test_types(entries):
    spy = next(e for e in entries if e.ticker == "SPY")
    assert spy.added == date(2026, 12, 20)
    assert spy.futures_based is False
    assert spy.legal_form == "uit"
    uso = next(e for e in entries if e.ticker == "USO")
    assert uso.futures_based is True and uso.legal_form == "commodity_pool"
    assert uso.benchmark_name is None  # blank = not verified


def test_validate_rejects_duplicate_ticker(entries):
    with pytest.raises(ValueError, match="SPY"):
        validate_catalog([*entries, entries[0]])


def test_validate_rejects_bad_vocabulary(entries):
    bad = replace(entries[0], asset_class="crypto")
    with pytest.raises(ValueError, match="asset_class"):
        validate_catalog([bad, *entries[1:]])


def test_entry_is_frozen(entries):
    assert isinstance(entries[0], CatalogEntry)
    with pytest.raises(AttributeError):
        entries[0].ticker = "X"


NON_OPEN_END = {
    "SPY": "uit", "DIA": "uit", "MDY": "uit",
    "GLD": "grantor_trust", "IAU": "grantor_trust", "SLV": "grantor_trust",
    "FXE": "grantor_trust", "FXY": "grantor_trust", "FXF": "grantor_trust",
    "FXB": "grantor_trust", "FXC": "grantor_trust", "FXA": "grantor_trust",
    "DBC": "commodity_pool", "DBA": "commodity_pool", "GSG": "commodity_pool",
    "USO": "commodity_pool", "UUP": "commodity_pool",
}  # fmt: skip


def test_legal_forms_pinned(entries):  # review: QQQ became an open-end fund in 2025
    got = {e.ticker: e.legal_form for e in entries if e.legal_form != "open_end_fund"}
    assert got == NON_OPEN_END
