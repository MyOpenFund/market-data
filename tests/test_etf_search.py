"""Search of the ETF catalogue in ordinary words. The table of questions was read by hand in both
directions: what must come, and what must not be there."""

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

import pytest

from market_data import etf_catalog
from market_data.etf_catalog import (
    catalog_info,
    load_catalog,
    load_exposure_groups,
    search_catalog,
)


def found(query, **kw):
    return [e.ticker for e in search_catalog(query, **kw)]


def test_every_group_has_a_label_and_every_label_a_group():
    groups = load_exposure_groups()
    assert set(groups) == {e.exposure_group for e in load_catalog()}
    assert all(code == g.code and g.label.strip() for code, g in groups.items())
    assert len({g.label for g in groups.values()}) == len(groups)


@pytest.mark.parametrize("change", ["missing", "extra"])
def test_a_label_file_that_does_not_match_the_catalogue_is_refused(monkeypatch, change):
    read = etf_catalog._read_csv

    def broken(name, columns):
        rows = read(name, columns)
        if name != etf_catalog.EXPOSURE_FILE:
            return rows
        extra = {"exposure_group": "nobody", "label": "x", "keywords": ""}
        return rows[1:] if change == "missing" else [*rows, extra]

    monkeypatch.setattr(etf_catalog, "_read_csv", broken)
    with pytest.raises(ValueError, match="us_large_cap_blend" if change == "missing" else "nobody"):
        load_exposure_groups()


EXACT = {
    "long US Treasuries": {"TLT", "VGLT"},
    "which ETFs give me long U.S. treasury bonds": {"TLT", "VGLT"},
    "20 year treasury": {"TLT"},
    "emerging markets bonds": {"EMB", "EMLC", "PCY"},
    "emerging markets in local currency": {"EMLC"},
    "gold": {"GLD", "IAU"},
    "iShares gold": {"IAU"},
    "S&P 500": {"SPY", "IVV", "VOO", "RSP"},
    "Nasdaq-100": {"QQQ"},
    "TIPS": {"TIP", "SCHP", "VTIP"},
    "cash": {"SHV", "BIL"},
    "junk bonds": {"HYG", "JNK"},
    "Japan": {"EWJ", "FXY"},
    "Japanese stocks": {"EWJ"},
    "semiconductors": {"SMH"},
    "US real estate": {"VNQ", "IYR", "SCHH", "XLRE"},
    "oil": {"XLE", "USO"},
    "United States small companies": {"IWM", "IJR", "VB"},
    "stocks outside the US": {"EFA", "VEA", "IEFA", "VXUS"},
    "bonds ex-US": {"BNDX", "BWX"},
    "euro dollar currency": {"FXE"},
    "tlt": {"TLT"},
    "small cap": {"IWM", "IJR", "VB"},
    "US large cap": {"SPY", "IVV", "VOO", "IWB", "QQQ", "RSP", "DIA", "IWD", "IWF"},
    "mid-cap": {"IJH", "MDY"},
    "large cap growth": {"QQQ", "IWF"},
    "dividend growth": {"VIG"},
    "S&P500": {"SPY", "IVV", "VOO", "RSP"},
    "60/40": {"AOR"},
    "40/60 portfolio": {"AOM"},
    "banks": {"XLF", "KRE", "BKLN"},
    "leveraged": set(),
    "leveraged loans": {"BKLN"},
    "non-US stocks": {"EFA", "VEA", "IEFA", "VXUS"},
    "ex-US bonds": {"BNDX", "BWX"},
    "Latin America": {"ILF", "EWZ", "EWW"},
    "FTSE developed markets": {"VEA", "VGK"},
    "Do you have an ETF tracking Germany?": {"EWG"},
    "BBB": set(),
    "bitcoin": set(),
    "emerging markets ex China": set(),
}


@pytest.mark.parametrize("query", EXACT)
def test_questions(query):
    assert set(found(query)) == EXACT[query]


def test_emerging_markets_lists_the_broad_funds_before_the_single_countries():
    out = found("emerging markets")
    broad = {"EEM", "VWO", "IEMG", "EMB", "EMLC", "PCY"}
    assert set(out[: len(broad)]) == broad
    assert set(out) == broad | {"MCHI", "FXI", "EWZ", "INDA", "EWT", "EWY", "EWW", "ILF"}


@pytest.mark.parametrize(
    ("query", "never"),
    [
        ("US equity", {"EFA", "VEA", "IEFA", "VXUS", "ACWI", "URTH", "EWZ"}),
        ("US bonds", {"BNDX", "BWX", "EMB", "PCY"}),
        ("US Treasuries", {"BWX", "BNDX"}),
        ("Japan", {"EPP"}),
        ("hedged bonds", {"BWX"}),
        ("us", {"EWA", "RWX", "GLD"}),  # a whole word, and not one the ETF leaves out
    ],
)
def test_what_must_not_be_there(query, never):
    out = set(found(query))
    assert out and not out & never


def test_america_is_the_us_and_not_latin_america():
    assert found("American stocks") == found("America stocks") == found("US stocks")
    assert len(found("US stocks")) > 35 and not set(found("US stocks")) & {"ILF", "EWZ", "EWW"}


def test_the_fund_named_for_it_comes_first():
    assert found("agriculture") == ["DBA", "DBC", "GSG"]
    assert found("total market")[0] == "VTI" and "GSG" not in found("total market")
    assert "BNDX" not in found("currency")


def test_region_codes_and_filler_words_match_nothing_by_themselves():
    assert found("de") == found("it") == found("ca") == []
    for blank in ("", "  ", "which ETFs", "give me the fund"):
        with pytest.raises(ValueError, match="word"):
            search_catalog(blank)


def test_class_words_and_class_filter():
    mixed = {"AOR", "AOK", "AOM", "AOA"}  # portfolios of stocks and bonds
    bonds = {e.ticker for e in load_catalog() if e.asset_class == "fixed_income"}
    assert len(bonds) == 27 and set(found("bonds")) == bonds | mixed
    assert set(found("stocks")) >= {e.ticker for e in load_catalog() if e.asset_class == "equity"}
    assert len(search_catalog(asset_class="currency")) == 7
    assert found("gold", asset_class="equity") == []
    assert len(search_catalog()) == 120
    with pytest.raises(ValueError, match="crypto"):
        search_catalog(asset_class="crypto")


def test_an_etf_leaves_the_search_on_its_removal_day(monkeypatch):
    entries, today = load_catalog(), datetime.now(UTC).date()

    def removed_on(day):
        return [replace(e, removed=day) if e.ticker == "IAU" else e for e in entries]

    monkeypatch.setattr(etf_catalog, "load_catalog", lambda code: removed_on(today))
    assert found("gold") == ["GLD"]
    later = today + timedelta(days=2)
    monkeypatch.setattr(etf_catalog, "load_catalog", lambda code: removed_on(later))
    assert found("gold") == ["GLD", "IAU"]


def test_catalog_info_states_the_choice_and_its_bias():
    info = catalog_info()
    assert info.code == "mof_etf_v1" and info.chosen_on == date(2026, 12, 20)
    assert "after the fact" in info.selection_note and "backtest" in info.selection_note
    with pytest.raises(ValueError, match="nope"):
        catalog_info("nope")


@pytest.mark.parametrize("code", ["../etf_catalog/mof_etf_v1", "../../../../etc/passwd", "nope"])
def test_an_unknown_catalogue_is_refused_before_any_file_is_read(code, monkeypatch):
    monkeypatch.setattr(etf_catalog, "_read_csv", lambda *a: pytest.fail("a file was read"))
    for call in (load_catalog, load_exposure_groups, lambda c: search_catalog("gold", code=c)):
        with pytest.raises(ValueError, match="unknown catalogue"):
            call(code)
