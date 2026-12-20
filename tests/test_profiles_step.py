"""The profiles step: gather SEC/OpenFIGI facts, build, land (chantier 6, plan B4)."""

import json
from datetime import UTC, date, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS, PRICES

from market_data import cli, pipeline
from market_data.cli import EXIT_ERROR, EXIT_OK
from market_data.etf_catalog import CatalogEntry
from market_data.resolve.sec_funds import NCEN_SCHEMA, SERIES_CLASS_SCHEMA
from market_data.sources import sources

LOAD = datetime(2026, 12, 1, 12, tzinfo=UTC)  # in the past whatever the clock
GLD_ID = "mof:" + "a" * 32
GLD_FIGI = "BBG000CRF6Q8"
GLD = CatalogEntry("GLD", GLD_FIGI, "gold", "commodity", "global", "grantor_trust", "SPDR",
                   "LBMA Gold Price PM", False, date(2026, 11, 30))  # fmt: skip


def _ids():
    row = dict(instrument_id=GLD_ID, id_scheme="composite_figi", id_value=GLD_FIGI, valid_to=None,
               link_reason=None, known_at_basis="load_time", valid_date=date(2026, 12, 2),
               known_at=datetime(2026, 12, 2, tzinfo=UTC), known_at_kind="collected",
               source_code="massive", source_doc_id=None)  # fmt: skip
    return pa.Table.from_pylist([row], schema=INSTRUMENT_IDENTIFIERS.schema)


def _inputs(forms=("10-K",), figi_type="ETP"):
    return pipeline.ProfileInputs(
        ncen=NCEN_SCHEMA.empty_table(),
        series_classes=SERIES_CLASS_SCHEMA.empty_table(),
        company_ciks={"GLD": "0001222333"},
        forms_by_cik={"0001222333": set(forms)},
        figi_types={GLD_FIGI: figi_type},
    )


class _FakeSec:
    def __init__(self):
        self.calls = []

    def fetch_ncen(self, quarter):
        self.calls.append(("ncen", quarter))
        return b"zip"

    def fetch_series_classes(self, year):
        self.calls.append(("series", year))
        return b"csv"

    def fetch_company_tickers(self):
        return json.dumps({"0": {"cik_str": 1222333, "ticker": "GLD", "title": "t"}}).encode()

    def fetch_submissions(self, cik):
        self.calls.append(("submissions", cik))
        return {"filings": {"recent": {"form": ["10-K"]}}}


def test_gather_profile_inputs(monkeypatch):
    monkeypatch.setattr(pipeline, "parse_ncen", lambda b: NCEN_SCHEMA.empty_table())
    monkeypatch.setattr(pipeline, "parse_ncen_uit_ciks", lambda b: {"0000884394"})
    monkeypatch.setattr(
        pipeline, "parse_series_classes", lambda b: SERIES_CLASS_SCHEMA.empty_table()
    )
    sec = _FakeSec()
    got = pipeline.gather_profile_inputs(
        [GLD], sec, lambda entries: {GLD_FIGI: "ETP"}, ncen_quarters=["2026q2"], series_year=2026
    )
    assert got.company_ciks == {"GLD": "0001222333"}
    assert got.forms_by_cik == {"0001222333": {"10-K"}}
    assert got.figi_types == {GLD_FIGI: "ETP"}
    assert got.uit_ciks == frozenset({"0000884394"})
    assert ("ncen", "2026q2") in sec.calls and ("series", 2026) in sec.calls


def test_first_sessions_earliest_mapped_price():
    ids = _ids()
    sym = pa.Table.from_pylist(
        [dict(instrument_id=GLD_ID, id_scheme="source_symbol", id_value="massive:GLD",
              valid_to=None, link_reason=None, known_at_basis="load_time",
              valid_date=date(2000, 1, 3), known_at=datetime(2026, 12, 2, tzinfo=UTC),
              known_at_kind="collected", source_code="massive", source_doc_id=None)],
        schema=INSTRUMENT_IDENTIFIERS.schema,
    )  # fmt: skip
    prices = pa.Table.from_pylist(
        [dict(source_symbol="GLD", open=None, high=None, low=None, close=c, volume=None,
              currency="USD", price_basis="raw", known_at_basis="session_close", valid_date=d,
              known_at=datetime(d.year, d.month, d.day, 21, tzinfo=UTC), known_at_kind="published",
              source_code="massive", source_doc_id=None, volume_basis=None)
         for d, c in ((date(2004, 11, 19), 44.0), (date(2004, 11, 18), 44.4))],
        schema=PRICES.schema,
    )  # fmt: skip
    got = pipeline.catalog_first_sessions(prices, pa.concat_tables([ids, sym]))
    assert got == {GLD_ID: date(2004, 11, 18)}


def _profiles(tmp_path, inputs, write=True):
    return pipeline.profiles(
        [GLD],
        run_id="r1",
        started_at=LOAD,
        write=write,
        landing=tmp_path / "landing",
        reports=tmp_path / "reports",
        inputs=inputs,
        identifiers=_ids(),
        first_sessions={GLD_ID: date(2004, 11, 18)},
        published={},
        load_time=LOAD,
    )


def _landed(tmp_path):
    return sorted({p.parent.parent.name for p in (tmp_path / "landing").rglob("batch.json")})


def test_profiles_dry_run_writes_nothing(tmp_path):
    result = _profiles(tmp_path, _inputs(), write=False)
    assert result.outcome == "ok"
    assert result.counts["profiles"] == 1 and result.counts["conflicts"] == 0
    assert not (tmp_path / "landing").exists()


def test_profiles_write_batches(tmp_path):
    result = _profiles(tmp_path, _inputs())
    assert result.outcome == "ok"
    assert _landed(tmp_path) == ["catalog_members_v1", "instrument_profiles_v1", "sources_v1"]


def test_profiles_conflict_is_an_error_and_writes_nothing(tmp_path):
    result = _profiles(tmp_path, _inputs(figi_type="Common Stock"))
    assert result.outcome == "error"
    assert result.counts["conflicts"] == 1
    assert not (tmp_path / "landing").exists()
    conflicts = pq.read_table(next((tmp_path / "reports").rglob("conflicts.parquet")))
    assert conflicts.to_pylist()[0]["reason"] == "figi_not_etp"


def test_sources_declares_mof_catalog():
    info = {s.code: s for s in sources()}["mof_catalog"]
    assert info.redistribution is True and info.origin == "operator"


def test_cli_profiles_conflict_exit_1(tmp_path, monkeypatch):
    ids = tmp_path / "ids.parquet"
    pq.write_table(_ids(), ids)
    monkeypatch.setattr(cli, "_profile_inputs", lambda entries, args: _inputs(forms=("N-CEN",)))
    monkeypatch.setattr(cli, "load_catalog", lambda code: [GLD])
    monkeypatch.setenv("MOF_MARKET_REPORTS", str(tmp_path / "reports"))
    monkeypatch.delenv("OPEN_DATA_STORE_DATA_ROOT", raising=False)
    assert cli.main(["profiles", "--identifiers", str(ids)]) == EXIT_ERROR
    monkeypatch.setattr(cli, "_profile_inputs", lambda entries, args: _inputs())
    assert cli.main(["profiles", "--identifiers", str(ids)]) == EXIT_OK


@pytest.mark.parametrize("arg", [["--ncen-quarters", "2026-2"], ["--series-year", "26"]])
def test_cli_profiles_rejects_bad_period(tmp_path, monkeypatch, arg):
    monkeypatch.setenv("MOF_MARKET_REPORTS", str(tmp_path / "reports"))
    assert cli.main(["profiles", *arg]) == EXIT_ERROR
