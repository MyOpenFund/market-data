"""Nightly verdict over the ETF catalogue (chantier 6, plan B5)."""

from __future__ import annotations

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
from market_data.daily.config import ConfigError, DailyConfig
from market_data.daily.verdict import catalog_guard, quality_issues

LIVE, EXPORT, ETF_EXPORT = "fake_live", "fake_export", "fake_export_etf"
KNOWN = datetime(2026, 11, 1, tzinfo=UTC)
AS_OF = datetime(2026, 12, 18, 12, tzinfo=UTC)
A, B = "mof:" + "a" * 32, "mof:" + "b" * 32
D1, D2, D3 = date(2026, 12, 15), date(2026, 12, 16), date(2026, 12, 17)


def test_universe_set_parsing():
    c = DailyConfig.from_env({})
    assert c.verdict_universe == frozenset({"indices", "catalog"})
    assert c.verdict_catalogs == ("mof_etf_v1",)
    c = DailyConfig.from_env({"MOF_DAILY_VERDICT_UNIVERSE": "catalog"})
    assert c.verdict_universe == frozenset({"catalog"})
    for bad in ("all_mapped,catalog", "", "everything"):
        with pytest.raises(ConfigError, match="MOF_DAILY_VERDICT_UNIVERSE"):
            DailyConfig.from_env({"MOF_DAILY_VERDICT_UNIVERSE": bad})


def test_catalog_sizes_leaves_out_a_catalogue_that_is_not_packaged():
    config = DailyConfig.from_env({"MOF_DAILY_VERDICT_CATALOGS": "mine_v1 mof_etf_v1"})
    assert _steps.catalog_sizes(config) == {"mof_etf_v1": 120}


def _rows(schema, rows, **common):
    return pa.Table.from_pylist([{**common, **r} for r in rows], schema=schema)


_STAMP = dict(known_at=KNOWN, known_at_kind="collected", known_at_basis="load_time",
              source_doc_id=None)  # fmt: skip


def _members_tbl(*ids):
    return _rows(CATALOG_MEMBERS.schema, [dict(instrument_id=i) for i in ids],
                 catalog_code="mof_etf_v1", valid_to=None, valid_date=date(2026, 11, 1),
                 source_code="mof_catalog", **_STAMP)  # fmt: skip


def _profiles_tbl(**inception):
    return _rows(INSTRUMENT_PROFILES.schema,
                 [dict(instrument_id=i, inception_date=d) for i, d in inception.items()],
                 instrument_type="etf", status="active", valid_date=date(2026, 11, 1),
                 source_code="mof_catalog", **_STAMP)  # fmt: skip


def _ids(*rows):
    """source_symbol rows (instrument, '<code>:<symbol>', from, to)."""
    return _rows(INSTRUMENT_IDENTIFIERS.schema,
                 [dict(instrument_id=i, id_value=v, valid_date=f, valid_to=t,
                       source_code=v.split(":")[0]) for i, v, f, t in rows],
                 id_scheme="source_symbol", link_reason=None, **_STAMP)  # fmt: skip


def _view(members, profiles, identifiers, prices=None):
    inputs = _steps.Inputs(
        prices=prices if prices is not None else PRICES.schema.empty_table(),
        actions=CORPORATE_ACTIONS.schema.empty_table(),
        snapshots=INDEX_SNAPSHOTS.schema.empty_table(),
        identifiers=identifiers,
        profiles=profiles,
        catalog_members=members,
    )
    return _steps.StoreView(published={}, inputs=inputs, fingerprints=None, window=(D1, D3))


def _config(universe="catalog"):
    return DailyConfig.from_env({"MOF_DAILY_VERDICT_UNIVERSE": universe})


def test_catalog_member_without_window_prices_is_a_member():
    # no price in the read window: the profile's inception anchors the member, so its missing
    # cells are seen (never a quiet absence)
    view = _view(_members_tbl(A), _profiles_tbl(**{A: date(2004, 11, 18)}),
                 _ids((A, f"{LIVE}:GLD", date(2000, 1, 3), None)))  # fmt: skip
    got = _steps.members(view, _config(), as_of=AS_OF, snapshot_precedence=(), daily_code=LIVE)
    assert got.to_pylist() == [dict(instrument_id=A, index_code="mof_etf_v1",
                                    valid_from=date(2004, 11, 18), valid_to=None)]  # fmt: skip


F_A, F_B, F_X = "BBG000SYNA01", "BBG000SYNB01", "BBG000SYNX01"  # A's, B's, a stranger's


def _figi(instrument, figi, start=date(2000, 1, 3), end=None):
    """A composite FIGI label of the daily source."""
    return _rows(INSTRUMENT_IDENTIFIERS.schema,
                 [dict(instrument_id=instrument, id_value=figi, valid_date=start, valid_to=end)],
                 id_scheme="composite_figi", source_code=LIVE, link_reason=None,
                 **_STAMP)  # fmt: skip


def test_catalog_exit_from_delisting_evidence():
    ids = pa.concat_tables([_ids((A, f"{LIVE}:OLD", date(2000, 1, 3), None)), _figi(A, F_A)])
    view = _view(_members_tbl(A), _profiles_tbl(**{A: date(2004, 11, 18)}), ids)
    exits = _steps.catalog_exits(ids, {"OLD": date(2026, 12, 15)}, LIVE, {"XYZ": {F_X}})
    assert exits == {A: date(2026, 12, 16)}
    got = _steps.members(view, _config(), as_of=AS_OF, snapshot_precedence=(), daily_code=LIVE,
                         exits=exits)  # fmt: skip
    assert got["valid_to"].to_pylist() == [date(2026, 12, 16)]


def test_exit_reused_ticker():
    # XYZ delisted 2019 belonged to another instrument; the catalogue ETF took XYZ in 2021
    ids = _ids((B, f"{LIVE}:XYZ", date(2010, 1, 4), date(2019, 6, 1)),
               (A, f"{LIVE}:XYZ", date(2021, 1, 4), None))  # fmt: skip
    ids = pa.concat_tables([ids, _figi(B, F_B), _figi(A, F_A)])
    got = _steps.catalog_exits(ids, {"XYZ": date(2019, 5, 31)}, LIVE, {"XYZ": {F_A}})
    assert got == {B: date(2019, 6, 1)}


@pytest.mark.parametrize(
    "active",
    [
        {"NEW": {F_A}, "XYZ": {F_X}},  # renamed, the new ticker mapped to nothing
        {"NEW": {F_A}, "OLD": {F_X}},  # ... and the old one taken by another security
        {"OLD": {F_A}},  # listed again under its own ticker
        {"OLD": set(), "XYZ": {F_X}},  # its own ticker, without a composite FIGI
        None,  # no active list: aliveness unproved
    ],
)
@pytest.mark.parametrize("end", [None, date(2026, 12, 16)], ids=["open", "ended_with_the_ticker"])
def test_no_exit_while_the_active_list_carries_the_etf(active, end):
    ids = pa.concat_tables(
        [_ids((A, f"{LIVE}:OLD", date(2000, 1, 3), end)), _figi(A, F_A, end=end)]
    )
    assert _steps.catalog_exits(ids, {"OLD": date(2026, 12, 15)}, LIVE, active) == {}


def test_no_exit_from_an_earlier_holder_of_the_ticker():
    # the inactive list still names a dead listing of the ETF's ticker, inside its window (the
    # window starts at the first price seen, not at the ETF's launch)
    ids = pa.concat_tables([_ids((A, f"{LIVE}:XYZ", date(2015, 1, 2), None)), _figi(A, F_A)])
    delisted = {"XYZ": date(2019, 5, 31)}
    assert _steps.catalog_exits(ids, delisted, LIVE, {"XYZ": {F_A}}) == {}


@pytest.mark.parametrize(
    "corrected", [[], [_figi(A, F_X, end=date(2000, 1, 3))]], ids=["plain", "corrected_label"]
)
def test_exit_stands_when_another_security_took_the_ticker(corrected):
    # a label closed on its own first day was a mistake: the stranger's FIGI is not the ETF's
    ids = pa.concat_tables(
        [_ids((A, f"{LIVE}:OLD", date(2000, 1, 3), None)), _figi(A, F_A), *corrected]
    )
    got = _steps.catalog_exits(ids, {"OLD": date(2026, 12, 15)}, LIVE, {"OLD": {F_X}})
    assert got == {A: date(2026, 12, 16)}


def test_members_union():
    view = _view(_members_tbl(A), _profiles_tbl(**{A: date(2004, 11, 18)}),
                 _ids((A, f"{LIVE}:GLD", date(2000, 1, 3), None)))  # fmt: skip
    got = _steps.members(view, _config("indices,catalog"), as_of=AS_OF, snapshot_precedence=(),
                         daily_code=LIVE)  # fmt: skip
    assert set(got["index_code"].to_pylist()) == {"mof_etf_v1"}  # no snapshot stored here


def test_catalog_empty_guard():
    members = pa.table({"instrument_id": [A], "index_code": ["mof_etf_v1"],
                        "valid_from": [date(2004, 1, 2)], "valid_to": [None]},
                       schema=pa.schema([("instrument_id", pa.string()),
                                         ("index_code", pa.string()),
                                         ("valid_from", pa.date32()),
                                         ("valid_to", pa.date32())]))  # fmt: skip
    assert catalog_guard(members, ("mof_etf_v1",), [D1, D2]) == []
    assert catalog_guard(members.slice(0, 0), ("mof_etf_v1",), [D1]) == ["catalog_empty"]
    assert catalog_guard(members, ("other",), [D1]) == ["catalog_empty"]


def _resolved(*rows):
    out = [dict(instrument_id=i, session_date=d, close=c, volume=v, currency="USD",
                source_code=s) for i, d, c, v, s in rows]  # fmt: skip
    return pa.Table.from_pylist(out, schema=RESOLVED_PRICES_SCHEMA)


def _q(p, **kw):
    kw.setdefault("junction_sources", [(EXPORT, LIVE), (ETF_EXPORT, LIVE)])
    return quality_issues(p, RESOLVED_ACTIONS_SCHEMA.empty_table(), {A, B},
                          jump_threshold=0.9, junction_max_gap=0.25, **kw)  # fmt: skip


def test_junction_two_file_sources():
    p = _resolved((A, D1, 100.0, 1, EXPORT), (A, D2, 140.0, 1, LIVE),
                  (B, D1, 100.0, 1, ETF_EXPORT), (B, D2, 140.0, 1, LIVE))  # fmt: skip
    got = {(r["instrument_id"], r["issue"]) for r in _q(p).to_pylist()}
    assert got == {(A, "junction_gap"), (B, "junction_gap")}


def test_junction_single_pair_still_accepted():
    p = _resolved((A, D1, 100.0, 1, EXPORT), (A, D2, 140.0, 1, LIVE))
    assert _q(p, junction_sources=(EXPORT, LIVE)).num_rows == 1


def _basis(source, day):
    return {ETF_EXPORT: "regular_session", LIVE: "extended_23h"}.get(source)


def test_volume_basis_junction():
    p = _resolved((A, D1, 100.0, 1_000, ETF_EXPORT), (A, D2, 100.0, 5_000, LIVE),
                  (B, D1, 100.0, 1_000, ETF_EXPORT), (B, D2, 100.0, 1_200, LIVE))  # fmt: skip
    got = _q(p, volume_basis_of=_basis, volume_max_ratio=3.0).to_pylist()
    assert [(r["instrument_id"], r["issue"]) for r in got] == [(A, "volume_basis_junction")]


def test_volume_same_or_unknown_basis_not_checked():
    p = _resolved((A, D1, 100.0, 1_000, EXPORT), (A, D2, 100.0, 9_000, LIVE))
    assert _q(p, volume_basis_of=_basis, volume_max_ratio=3.0).num_rows == 0  # EXPORT unknown
