import json
import re
import shutil
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from open_data_store.contracts.rules import conform
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS
from open_data_store.market._mapping import resolve, symbol_mappings
from open_data_store.market.asof import latest
from open_data_store.market.membership import membership_intervals, unresolved_members
from open_data_store.market.returns import resolve_prices
from open_data_store.sources import SourceInfo, describe_sources

from market_data.adapters.base import RAW_SYMBOL_SCHEMA
from market_data.adapters.file import FileHistory
from market_data.resolve.mapping import (
    AMBIGUOUS_SEVERAL_COMPOSITES,
    AMBIGUOUS_WINDOW_CLOSED,
    CHANGED_COMPOSITE,
    CHANGED_EXPORT_COMPOSITE,
    LABEL_ANSWER_NOT_APPLIED,
    LISTED_NOT_PRICED,
    MANUAL_MAPPING_ENV,
    MANUAL_SCHEMA,
    MANUAL_SOURCE,
    OBSERVATION_INPUT_SCHEMA,
    OPENFIGI_SOURCE,
    REPORT_SCHEMA,
    SEC_SOURCE,
    SPAN_SCHEMA,
    UNRESOLVED_NO_COMPOSITE,
    UNRESOLVED_NO_SPAN,
    build_mapping,
    combine_spans,
    link_issuers,
    load_manual_mapping,
    spans_from_dates,
    spans_from_fetch_log,
)
from market_data.resolve.openfigi import figi_results
from market_data.tokens import token

LOAD = datetime(2024, 6, 3, 8, 0, tzinfo=UTC)
LATER = LOAD + timedelta(days=1)
END = date(2024, 5, 31)  # last date of every synthetic span
RECORDED = Path(__file__).parent / "fixtures" / "openfigi" / "mapping_response.json"
FIXTURE = Path(__file__).parent / "fixtures" / "history_file"
SALT = b"synthetic-test-salt-0123456789"
MOF_ID = re.compile(r"mof:[0-9a-f]{32}")

# Synthetic composite FIGIs (format only; no real security)
CX, CY, CV, C1, C2, CL, CD, CA, CB = (
    "BBG000SYNX01",
    "BBG000SYNY02",
    "BBG000SYNV03",
    "BBG000SYN104",
    "BBG000SYN205",
    "BBG000SYNL06",
    "BBG000SYND07",
    "BBG000SYNA08",
    "BBG000SYNB09",
)


def ob(src, sym, scheme, value, start=None, end=None, name=None) -> dict:
    return {
        "source_code": src,
        "source_symbol": sym,
        "id_scheme": scheme,
        "id_value": value,
        "valid_date": start,
        "valid_to": end,
        "name": name,
    }


def observations(*rows: dict) -> pa.Table:
    return pa.Table.from_pylist(list(rows), schema=OBSERVATION_INPUT_SCHEMA)


def spans(*rows: tuple) -> pa.Table:
    keys = ("source_code", "source_symbol", "first_date", "last_date")
    return pa.Table.from_pylist([dict(zip(keys, r, strict=True)) for r in rows], schema=SPAN_SCHEMA)


def file_source(code: str) -> SourceInfo:
    """A synthetic history-file declaration (origin ``file``)."""
    return SourceInfo(code, "synthetic licence", origin="file")


# the installed declarations plus the synthetic file sources the tests use
SOURCES = {
    **describe_sources(),
    "private_history": file_source("private_history"),
    "my_export": file_source("my_export"),
}


def build(obs=None, figi=None, **kw):
    kw.setdefault("load_time", LOAD)
    kw.setdefault("sources", SOURCES)
    return build_mapping(obs if obs is not None else observations(), figi, **kw)


def rows_of(table: pa.Table, **match) -> list[dict]:
    return [r for r in table.to_pylist() if all(r[k] == v for k, v in match.items())]


def mapping_rows_of(ids: pa.Table, instrument_id: str) -> tuple:
    """(first start, last end) of an instrument's mapping windows (end None when one is open)."""
    rows = rows_of(ids, id_scheme="source_symbol", instrument_id=instrument_id)
    ends = [r["valid_to"] for r in rows]
    return min(r["valid_date"] for r in rows), (None if None in ends else max(ends))


def mapping_rows(result, value: str) -> list[dict]:
    rows = rows_of(result.identifiers, id_scheme="source_symbol", id_value=value)
    return sorted(rows, key=lambda r: r["valid_date"])


def instrument_of(identifiers: pa.Table, composite: str) -> str:
    found = {r["instrument_id"] for r in rows_of(identifiers, id_scheme="composite_figi")
             if r["id_value"] == composite}  # fmt: skip
    assert len(found) == 1, found
    return found.pop()


def report(table: pa.Table) -> dict:
    return {(r["source_code"], r["source_symbol"]): r for r in table.to_pylist()}


# --- recycled ticker, venue change -------------------------------------------------------------


def recycled_inputs():
    obs = observations(
        ob("massive", "ABC", "composite_figi", CX, date(2005, 1, 3), date(2010, 7, 1)),
        ob("massive", "ABC", "ticker", "ABC", date(2005, 1, 3), date(2010, 7, 1)),
        ob("massive", "ABC", "composite_figi", CY, date(2012, 3, 1)),
        ob("massive", "ABC", "ticker", "ABC", date(2012, 3, 1)),
    )
    return obs, spans(("massive", "ABC", date(2005, 1, 3), END))


def test_recycled_ticker_two_instruments():
    obs, sp = recycled_inputs()
    result = build(obs, spans=sp)
    x, y = instrument_of(result.identifiers, CX), instrument_of(result.identifiers, CY)
    assert x != y and MOF_ID.fullmatch(x) and MOF_ID.fullmatch(y)
    rows = mapping_rows(result, "massive:ABC")
    assert [(r["instrument_id"], r["valid_date"], r["valid_to"]) for r in rows] == [
        (x, date(2005, 1, 3), date(2010, 7, 1)),
        (y, date(2012, 3, 1), END + timedelta(days=1)),  # span end + 1 day, half-open
    ]
    assert all(r["link_reason"] is None and r["source_code"] == "massive" for r in rows)
    # identifier observations land on the instrument whose window they fall in
    tickers = rows_of(result.identifiers, id_scheme="ticker")
    assert {(r["instrument_id"], r["valid_date"]) for r in tickers} == {
        (x, date(2005, 1, 3)),
        (y, date(2012, 3, 1)),
    }
    # the store resolves the symbol to each instrument on its own dates
    m = symbol_mappings(result.identifiers)
    assert resolve(m, "massive:ABC", date(2008, 5, 1)) == x
    assert resolve(m, "massive:ABC", date(2011, 5, 2)) is None
    assert resolve(m, "massive:ABC", date(2020, 5, 1)) == y
    # the gap between the two holders is mapped to nobody, and reported
    assert result.unresolved.to_pylist() == [
        {"source_code": "massive", "source_symbol": "ABC", "reason": "uncovered_span",
         "candidates": 2}
    ]  # fmt: skip
    assert result.ambiguous.num_rows == 0 and result.labels_left_out.num_rows == 0
    assert set(result.minted) == {x, y}


def test_venue_change_same_instrument():
    obs = observations(
        ob("private_history", "t_aaaa", "composite_figi", CV, date(2024, 5, 31)),
        ob("private_history", "t_bbbb", "composite_figi", CV, date(2024, 5, 31)),
        ob("tiingo", "VVV", "composite_figi", CV),
    )
    sp = spans(
        ("private_history", "t_aaaa", date(2001, 1, 2), date(2010, 12, 31)),
        ("private_history", "t_bbbb", date(2011, 1, 3), END),
        ("tiingo", "VVV", date(2001, 1, 2), END),
    )
    result = build(obs, spans=sp)
    v = instrument_of(result.identifiers, CV)
    a, b = (
        mapping_rows(result, "private_history:t_aaaa"),
        mapping_rows(result, "private_history:t_bbbb"),
    )
    assert [(r["instrument_id"], r["link_reason"]) for r in a + b] == [(v, "venue_change")] * 2
    assert (a[0]["valid_date"], a[0]["valid_to"]) == (date(2001, 1, 2), date(2011, 1, 1))
    # a single symbol of another source on the same instrument is a plain observation
    assert [(r["instrument_id"], r["link_reason"]) for r in mapping_rows(result, "tiingo:VVV")] == [
        (v, None)
    ]
    # one instrument, one id; the store resolves both tokens to it
    assert len(set(result.identifiers["instrument_id"].to_pylist())) == 1
    m = symbol_mappings(result.identifiers)
    assert resolve(m, "private_history:t_aaaa", date(2005, 1, 3)) == v
    assert resolve(m, "private_history:t_bbbb", date(2015, 1, 2)) == v


# --- ambiguous, unresolved ---------------------------------------------------------------------


def test_ambiguous_not_mapped():
    obs = observations(
        ob("massive", "AMB", "composite_figi", C1, date(2010, 1, 4)),
        ob("massive", "AMB", "composite_figi", C2, date(2015, 1, 2)),
        ob("massive", "AMB", "ticker", "AMB", date(2010, 1, 4)),
    )
    series = [("massive", "SYNA"), ("massive", "GONE"), ("massive", "SYNB"), ("tiingo", "SYNC")]
    figi = figi_results(series, json.loads(RECORDED.read_text()))
    sp = spans(*[(s, sym, date(2010, 1, 4), END) for s, sym in [("massive", "AMB"), *series]])
    result = build(obs, figi, spans=sp)
    amb = report(result.ambiguous)
    assert set(amb) == {("massive", "AMB"), ("massive", "SYNB")}
    assert amb[("massive", "AMB")] == {
        "source_code": "massive",
        "source_symbol": "AMB",
        "reason": AMBIGUOUS_SEVERAL_COMPOSITES,
        "candidates": 2,
    }
    assert amb[("massive", "SYNB")]["candidates"] == 2
    assert result.ambiguous.schema == REPORT_SCHEMA
    ids = result.identifiers
    for value in ("massive:AMB", "massive:SYNB"):
        assert not mapping_rows(result, value)
    assert not {C1, C2, "BBG000SYNC20", "BBG000SYNC21", "AMB"} & set(ids["id_value"].to_pylist())
    # SYNC: two FIGIs of one composite are one candidate, resolved
    assert len(mapping_rows(result, "tiingo:SYNC")) == 1


def test_unresolved_reported():
    obs = observations(
        ob("massive", "NODATE", "composite_figi", CX),  # no span, no date
        ob("massive", "NOFIGI", "ticker", "NOFIGI", date(2020, 1, 2)),
    )
    series = [("massive", "SYNA"), ("massive", "GONE"), ("massive", "SYNB"), ("tiingo", "SYNC")]
    figi = figi_results(series, json.loads(RECORDED.read_text()))
    sp = spans(("massive", "GONE", date(2010, 1, 4), END), ("tiingo", "ONLYSPAN", None, END))
    result = build(obs, figi, spans=sp)
    unr = report(result.unresolved)
    assert unr[("massive", "GONE")]["reason"] == UNRESOLVED_NO_COMPOSITE
    assert unr[("massive", "GONE")]["candidates"] == 0
    assert unr[("tiingo", "ONLYSPAN")]["reason"] == UNRESOLVED_NO_COMPOSITE
    # with spans given, NOFIGI and NODATE (no span) are only listed, never priced
    listed = report(result.listed_not_priced)
    assert set(listed) == {("massive", "NOFIGI"), ("massive", "NODATE")}
    assert ("massive", "NOFIGI") not in unr and ("massive", "NODATE") not in unr
    # without any span table they are reported as before
    unr = report(build(obs, figi).unresolved)
    assert unr[("massive", "NOFIGI")]["reason"] == UNRESOLVED_NO_COMPOSITE
    assert unr[("massive", "NODATE")]["reason"] == UNRESOLVED_NO_SPAN
    assert unr[("massive", "NODATE")]["candidates"] == 1
    # SYNA (no span) and SYNC (no span) have an OpenFIGI composite but nothing dates them
    assert unr[("massive", "SYNA")]["reason"] == UNRESOLVED_NO_SPAN
    assert result.unresolved.schema == REPORT_SCHEMA
    assert not mapping_rows(result, "massive:GONE")
    assert "NOFIGI" not in result.identifiers["id_value"].to_pylist()


def test_single_composite_takes_the_whole_span():
    # A file-adapter label is dated at the export; the span, not the label date, bounds it.
    obs = observations(ob("private_history", "t_cccc", "composite_figi", CX, date(2024, 5, 31)))
    sp = spans(("private_history", "t_cccc", date(1999, 1, 4), date(2003, 6, 30)))
    rows = mapping_rows(build(obs, spans=sp), "private_history:t_cccc")
    assert [(r["valid_date"], r["valid_to"]) for r in rows] == [
        (date(1999, 1, 4), date(2003, 7, 1))
    ]


def test_without_span_a_dated_observation_bounds_the_mapping():
    obs = observations(ob("massive", "DTD", "composite_figi", CX, date(2020, 1, 2)))
    rows = mapping_rows(build(obs), "massive:DTD")
    assert [(r["valid_date"], r["valid_to"]) for r in rows] == [(date(2020, 1, 2), None)]


# --- ids, existing, manual ---------------------------------------------------------------------


def test_ids_stable_across_runs():
    obs, sp = recycled_inputs()
    first = build(obs, spans=sp)
    x = instrument_of(first.identifiers, CX)
    more = pa.concat_tables(
        [obs, observations(ob("tiingo", "NEW", "composite_figi", CL, date(2020, 1, 2)))]
    )
    sp2 = pa.concat_tables([sp, spans(("tiingo", "NEW", date(2020, 1, 2), END))])
    second = build(more, spans=sp2, existing=first.identifiers, load_time=LATER)
    published = pa.concat_tables([first.identifiers, second.identifiers])
    assert instrument_of(published, CX) == x
    assert instrument_of(published, CY) == instrument_of(first.identifiers, CY)
    assert second.minted == (instrument_of(second.identifiers, CL),)
    # the massive series is unchanged: none of its published rows is written again
    assert rows_of(second.identifiers, source_code="massive") == []
    # a third run with the published history (both runs) still re-mints nothing
    third = build(more, spans=sp2, existing=published, load_time=LATER + timedelta(days=1))
    assert third.minted == ()


def test_map_keeps_published_tiingo_rows():
    # The daily job lands tiingo source_symbol rows itself; a map run seeing Massive only
    # neither re-derives nor closes them.
    obs, sp = recycled_inputs()
    first = build(obs, spans=sp)
    x = instrument_of(first.identifiers, CX)
    job_rows = pa.Table.from_pylist(
        [
            {
                "instrument_id": x,
                "id_scheme": "source_symbol",
                "id_value": "tiingo:ABC",
                "valid_to": None,
                "link_reason": None,
                "known_at_basis": "load_time",
                "valid_date": date(2005, 1, 3),
                "known_at": LOAD + timedelta(hours=1),
                "known_at_kind": "collected",
                "source_code": "tiingo",
                "source_doc_id": None,
            }
        ],
        schema=INSTRUMENT_IDENTIFIERS.schema,
    )
    existing = pa.concat_tables([first.identifiers, job_rows])
    second = build(obs, spans=sp, existing=existing, load_time=LATER)
    assert rows_of(second.identifiers, source_code="tiingo") == []
    assert [r for r in second.identifiers.to_pylist() if "tiingo" in r["id_value"]] == []


def test_existing_with_one_composite_on_two_instruments_refused():
    obs, sp = recycled_inputs()
    first = build(obs, spans=sp)
    broken = first.identifiers.to_pylist()
    twin = dict(next(r for r in broken if r["id_value"] == CX))
    twin["instrument_id"] = "mof:" + "0" * 32
    twin["source_code"] = "openfigi"
    existing = pa.Table.from_pylist([*broken, twin], schema=INSTRUMENT_IDENTIFIERS.schema)
    with pytest.raises(ValueError, match="composite FIGI on several instruments"):
        build(obs, spans=sp, existing=existing, load_time=LATER)


def write_manual(path: Path, rows: list[dict]) -> Path:
    cols = MANUAL_SCHEMA.names
    lines = [",".join(cols)]
    for r in rows:
        lines.append(",".join("" if r.get(c) is None else str(r[c]) for c in cols))
    path.write_text("\n".join(lines) + "\n")
    return path


def test_manual_mapping_wins(tmp_path):
    obs = observations(ob("massive", "HWX", "composite_figi", CA, date(2016, 11, 1)))
    sp = spans(("massive", "HWX", date(2005, 1, 3), END))
    first = build(obs, spans=sp)
    a = instrument_of(first.identifiers, CA)
    path = write_manual(
        tmp_path / "manual.csv",
        [
            {
                "source_code": "massive",
                "source_symbol": "HWX",
                "composite_figi": CB,
                "valid_date": "2005-01-03",
                "valid_to": "2016-11-01",
                "link_reason": "successor",
            },
            {
                "source_code": "massive",
                "source_symbol": "HWX",
                "instrument_id": a,
                "valid_date": "2016-11-01",
            },
        ],
    )
    assert load_manual_mapping(env={}) is None
    manual = load_manual_mapping(env={MANUAL_MAPPING_ENV: str(path)})
    second = build(obs, spans=sp, existing=first.identifiers, manual=manual, load_time=LATER)
    b = instrument_of(second.identifiers, CB)
    new = [r for r in mapping_rows(second, "massive:HWX") if r["valid_to"] != r["valid_date"]]
    assert [
        (r["instrument_id"], r["source_code"], r["link_reason"], r["valid_to"]) for r in new
    ] == [
        (b, MANUAL_SOURCE, "successor", date(2016, 11, 1)),
        (a, MANUAL_SOURCE, "manual", None),
    ]
    # the automatic row published by the first run is closed (empty window), not left to clash
    closed = [r for r in mapping_rows(second, "massive:HWX") if r["valid_to"] == r["valid_date"]]
    assert [(r["source_code"], r["instrument_id"]) for r in closed] == [("massive", a)]
    published = pa.concat_tables([first.identifiers, second.identifiers])
    m = symbol_mappings(published)
    assert resolve(m, "massive:HWX", date(2010, 1, 4)) == b
    assert resolve(m, "massive:HWX", date(2020, 1, 2)) == a
    # a run without the manual file keeps the published manual rows winning
    third = build(obs, spans=sp, existing=published, load_time=LATER + timedelta(days=1))
    assert mapping_rows(third, "massive:HWX") == []  # the published manual rows stand as is
    m = symbol_mappings(pa.concat_tables([published, third.identifiers]))
    assert resolve(m, "massive:HWX", date(2010, 1, 4)) == b
    assert third.minted == ()


def test_manual_mapping_refuses_bad_rows_without_echoing(tmp_path):
    secret_symbol = "t_privatetoken0001"
    good = {
        "source_code": "private_history",
        "source_symbol": secret_symbol,
        "composite_figi": CB,
        "valid_date": "2005-01-03",
    }
    cases = [
        ({**good, "link_reason": "because"}, "link_reason"),
        ({**good, "instrument_id": "mof:" + "1" * 32}, "exactly one of"),
        ({**good, "composite_figi": None}, "exactly one of"),
        ({**good, "valid_date": None}, "valid_date"),
        ({**good, "composite_figi": "not-a-figi"}, "composite_figi"),
        ({**good, "valid_to": "2005-01-03"}, "valid_to"),
        ({**good, "source_code": "Nope!"}, "source_code"),
    ]
    for row, match in cases:
        path = write_manual(tmp_path / "m.csv", [good, row])
        with pytest.raises(ValueError, match=match) as exc:
            load_manual_mapping(path)
        assert secret_symbol not in str(exc.value) and "row 2" in str(exc.value)
    (tmp_path / "short.csv").write_text("source_code,source_symbol\nmassive,A\n")
    with pytest.raises(ValueError, match="missing column"):
        load_manual_mapping(tmp_path / "short.csv")
    # an unknown instrument_id is refused at build time (typo guard)
    path = write_manual(
        tmp_path / "m.csv", [{**good, "composite_figi": None, "instrument_id": "mof:" + "2" * 32}]
    )
    with pytest.raises(ValueError, match="unknown instrument_id") as exc:
        build(manual=load_manual_mapping(path))
    assert secret_symbol not in str(exc.value)
    # one series, two targets, overlapping dates: refused before the store would raise
    path = write_manual(tmp_path / "m.csv", [good, {**good, "composite_figi": CA}])
    with pytest.raises(ValueError, match="rows 1 and 2: overlapping") as exc:
        build(manual=load_manual_mapping(path))
    assert secret_symbol not in str(exc.value)


# --- sources and labels ------------------------------------------------------------------------


def test_private_labels_keep_source_private_history():
    obs = observations(
        ob("private_history", "t_dddd", "composite_figi", CX, date(2024, 5, 31)),
        ob("private_history", "t_dddd", "export_member_id", "SYN UN Equity", date(2024, 5, 31)),
        ob("private_history", "t_dddd", "export_name", "Synthetic Co", date(2024, 5, 31)),
        ob("private_history", "t_dddd", "ticker", "SYN", date(2024, 5, 31)),
    )
    sp = spans(("private_history", "t_dddd", date(2001, 1, 2), END))
    ids = build(obs, spans=sp).identifiers
    # provenance: an observed label stays under the source that observed it
    assert {r["source_code"] for r in ids.to_pylist()} == {"private_history"}


def test_openfigi_rows_dated_at_load_under_openfigi():
    series = [("massive", "SYNA"), ("massive", "GONE"), ("massive", "SYNB"), ("tiingo", "SYNC")]
    figi = figi_results(series, json.loads(RECORDED.read_text()))
    sp = spans(
        ("massive", "SYNA", date(2010, 1, 4), END), ("tiingo", "SYNC", date(2012, 1, 3), END)
    )
    result = build(None, figi, spans=sp)
    syna = instrument_of(result.identifiers, "BBG000SYNC10")
    rows = [r for r in result.identifiers.to_pylist() if r["instrument_id"] == syna]
    labels = {(r["id_scheme"], r["id_value"], r["source_code"]) for r in rows}
    assert labels == {
        ("source_symbol", "massive:SYNA", "massive"),
        ("composite_figi", "BBG000SYNC10", OPENFIGI_SOURCE),
        ("figi", "BBG000SYNC10", OPENFIGI_SOURCE),
        ("share_class_figi", "BBG001SYNS10", OPENFIGI_SOURCE),
        ("ticker", "SYNA", OPENFIGI_SOURCE),
    }
    # present-time answers: dated at the load, open-ended, never at the span start
    derived = [r for r in rows if r["id_scheme"] != "source_symbol"]
    assert {(r["valid_date"], r["valid_to"]) for r in derived} == {(LOAD.date(), None)}
    sync = instrument_of(result.identifiers, "BBG000SYNC30")
    figis = rows_of(result.identifiers, instrument_id=sync, id_scheme="figi")
    assert {r["id_value"] for r in figis} == {"BBG000SYNC30", "BBG000SYNX31"}


def test_observation_composite_wins_over_openfigi():
    figi = figi_results([("massive", "SYNA")], [json.loads(RECORDED.read_text())[0]])
    obs = observations(ob("massive", "SYNA", "composite_figi", CX, date(2010, 1, 4)))
    result = build(obs, figi, spans=spans(("massive", "SYNA", date(2010, 1, 4), END)))
    assert [r["instrument_id"] for r in mapping_rows(result, "massive:SYNA")] == [
        instrument_of(result.identifiers, CX)
    ]
    assert "openfigi" not in result.identifiers["source_code"].to_pylist()


def test_unknown_observation_scheme_refused():
    obs = observations(ob("massive", "A", "source_symbol", "massive:A", date(2020, 1, 2)))
    with pytest.raises(ValueError, match="id_scheme"):
        build(obs)


def test_outputs_conform_and_known_at():
    obs, sp = recycled_inputs()
    result = build(obs, spans=sp)
    out = conform(INSTRUMENT_IDENTIFIERS, result.identifiers, now=LATER)
    assert out.num_rows == result.identifiers.num_rows
    assert set(result.identifiers["known_at"].to_pylist()) == {LOAD}
    assert set(result.identifiers["known_at_kind"].to_pylist()) == {"collected"}
    assert set(result.identifiers["known_at_basis"].to_pylist()) == {"load_time"}
    with pytest.raises(ValueError, match="timezone"):
        build(obs, spans=sp, load_time=datetime(2024, 6, 3))
    empty = build()
    assert empty.identifiers.num_rows == 0
    assert empty.identifiers.schema == INSTRUMENT_IDENTIFIERS.schema


# --- issuer link -------------------------------------------------------------------------------


def issuer_inputs():
    obs = observations(
        ob("private_history", "t_live", "composite_figi", CL, date(2024, 5, 31)),
        ob("private_history", "t_live", "ticker", "LIV", date(2024, 5, 31)),
        ob("private_history", "t_dead", "composite_figi", CD, date(2024, 5, 31)),
        # a dead member's last ticker, since recycled by a current company
        ob("private_history", "t_dead", "ticker", "ZZZ", date(2024, 5, 31)),
        ob("massive", "MOVED", "composite_figi", CX, date(2015, 1, 2)),
        ob("massive", "MOVED", "ticker", "OLDT", date(2015, 1, 2), date(2020, 1, 2)),
        ob("massive", "MOVED", "ticker", "NEWT", date(2020, 1, 2)),
    )
    sp = spans(
        ("private_history", "t_live", date(2001, 1, 2), END),
        ("private_history", "t_dead", date(2001, 1, 2), date(2015, 6, 30)),
        ("massive", "MOVED", date(2015, 1, 2), date(2024, 5, 30)),
    )
    sec = pa.table(
        {
            "cik": [320193, 1234, 777, 888],
            "ticker": ["LIV", "ZZZ", "OLDT", "NEWT"],
            "title": ["Synthetic Live", "Synthetic Z", "Synthetic Old", "Synthetic New"],
        }
    )
    return obs, sp, sec


def test_cik_linked_for_current_ticker_only():
    obs, sp, sec = issuer_inputs()
    ids = build(obs, spans=sp).identifiers
    linked = link_issuers(ids, sec, load_time=LATER, as_of=END)
    ciks = rows_of(linked, id_scheme="cik")
    live, moved = instrument_of(ids, CL), instrument_of(ids, CX)
    assert {(r["instrument_id"], r["id_value"]) for r in ciks} == {
        (live, "0000320193"),
        (moved, "0000000888"),  # its current ticker, not the closed one
    }
    # provenance: the link is SEC's, whatever series carry the instrument
    assert {r["instrument_id"]: r["source_code"] for r in ciks} == {
        live: SEC_SOURCE,
        moved: SEC_SOURCE,
    }
    assert all(r["known_at"] == LATER for r in ciks)
    assert instrument_of(ids, CD) not in {r["instrument_id"] for r in ciks}  # dead: no link
    # input rows kept; the result conforms
    assert linked.num_rows == ids.num_rows + 2
    conform(INSTRUMENT_IDENTIFIERS, linked, now=LATER)


def test_cik_not_linked_when_two_current_instruments_claim_a_ticker():
    obs, sp, sec = issuer_inputs()
    obs = pa.concat_tables(
        [
            obs,
            observations(
                ob("tiingo", "LV2", "composite_figi", CY), ob("tiingo", "LV2", "ticker", "LIV")
            ),
        ]
    )
    sp = pa.concat_tables([sp, spans(("tiingo", "LV2", date(2010, 1, 4), END))])
    ids = build(obs, spans=sp).identifiers
    linked = link_issuers(ids, sec, load_time=LATER, as_of=END)
    assert {r["id_value"] for r in rows_of(linked, id_scheme="cik")} == {"0000000888"}


def test_cik_staleness_is_a_parameter():
    obs, sp, sec = issuer_inputs()
    ids = build(obs, spans=sp).identifiers
    linked = link_issuers(ids, sec, load_time=LATER, as_of=date(2015, 7, 1), max_staleness_days=5)
    dead = instrument_of(ids, CD)
    assert dead in {r["instrument_id"] for r in rows_of(linked, id_scheme="cik")}


# --- spans and the end-to-end path ------------------------------------------------------------


def test_spans_from_fetch_log_and_dates():
    from open_data_store.contracts.standard.market import FETCH_LOG

    base = {
        "fetch_id": "f",
        "row_count": 0,
        "archive_ref": None,
        "known_at_basis": "fetch_time",
        "valid_date": date(2024, 6, 1),
        "known_at": LOAD,
        "known_at_kind": "collected",
        "source_doc_id": None,
    }
    log = pa.Table.from_pylist(
        [
            {**base, "source_code": "s", "source_symbol": "A", "requested_from": date(2001, 1, 2),
             "requested_to": date(2024, 6, 1), "returned_from": date(2001, 1, 3),
             "returned_to": date(2010, 5, 3), "status": "ok"},
            {**base, "source_code": "s", "source_symbol": "B", "requested_from": date(2005, 1, 3),
             "requested_to": date(2024, 6, 1), "returned_from": None, "returned_to": None,
             "status": "empty"},
            {**base, "source_code": "s", "source_symbol": "A", "fetch_id": "g",
             "requested_from": None, "requested_to": None, "returned_from": date(2010, 5, 4),
             "returned_to": date(2011, 1, 3), "status": "ok"},
        ],
        schema=FETCH_LOG.schema,
    )  # fmt: skip
    got = {(r["source_symbol"]): (r["first_date"], r["last_date"])
           for r in spans_from_fetch_log(log).to_pylist()}  # fmt: skip
    # B returned nothing: requested_to is never a span end, so no span at all
    assert got == {"A": (date(2001, 1, 2), date(2011, 1, 3))}
    snaps = pa.table(
        {"source_code": ["s"], "source_symbol": ["B"], "valid_date": [date(2008, 9, 30)]}
    )
    got = {r["source_symbol"]: (r["first_date"], r["last_date"])
           for r in spans_from_fetch_log(log, snapshots=snaps).to_pylist()}  # fmt: skip
    assert got["B"] == (date(2005, 1, 3), date(2008, 9, 30))
    dated = pa.table(
        {
            "source_code": ["s", "s"],
            "source_symbol": ["A", "A"],
            "valid_date": [date(2000, 6, 30), date(2012, 1, 31)],
        }
    )
    merged = combine_spans(spans_from_fetch_log(log), spans_from_dates(dated))
    got = {r["source_symbol"]: (r["first_date"], r["last_date"]) for r in merged.to_pylist()}
    assert got["A"] == (date(2000, 6, 30), date(2012, 1, 31))
    assert merged.schema == SPAN_SCHEMA


def test_end_to_end_file_adapter_resolves_in_the_store(tmp_path):
    src = tmp_path / "export"
    shutil.copytree(FIXTURE, src)
    load = datetime(2020, 4, 3, 9, 0, tzinfo=UTC)
    fh = FileHistory(src, salt=SALT, max_non_session_share=0.5)
    loaded = fh.build_all(load)
    sp = spans_from_fetch_log(loaded.fetch_log, snapshots=loaded.index_snapshots)
    obs = loaded.observations.select(OBSERVATION_INPUT_SCHEMA.names)
    # the export's own declaration (origin file) is what makes its labels export-dated
    sources = describe_sources(present=[fh.source_code])
    sources[fh.source_code] = fh.info
    result = build_mapping(obs, None, load_time=load, spans=sp, sources=sources)
    ids = conform(INSTRUMENT_IDENTIFIERS, result.identifiers, now=load)

    def tok(member: str) -> str:
        return token("private_history", member, SALT)

    # EEE has no composite FIGI: reported, never dropped
    assert report(result.unresolved) == {
        ("private_history", tok("EEE ZZ Equity")): {
            "source_code": "private_history",
            "source_symbol": tok("EEE ZZ Equity"),
            "reason": UNRESOLVED_NO_COMPOSITE,
            "candidates": 0,
        }
    }
    by_member = {m: instrument_of(ids, f"BBG000FAKC0{i}") for i, m in
                 [(1, "AAA"), (2, "BBB"), (3, "CCC"), (4, "DDD"), (6, "FFF")]}  # fmt: skip

    # membership: every resolvable member of IDX1 resolves, EEE stays unresolved
    intervals = membership_intervals(loaded.index_snapshots, ids, index_code="IDX1", as_of=load)
    assert set(intervals["instrument_id"].to_pylist()) == {
        by_member["AAA"],
        by_member["BBB"],
        by_member["DDD"],
        by_member["FFF"],
    }
    bbb = rows_of(intervals, instrument_id=by_member["BBB"])
    assert [(r["valid_from"], r["valid_to"]) for r in bbb] == [
        (date(2020, 1, 31), date(2020, 2, 29))
    ]
    unres = unresolved_members(loaded.index_snapshots, ids, index_code="IDX1", as_of=load)
    assert unres["source_symbol"].to_pylist() == [tok("EEE ZZ Equity")]
    idx2 = membership_intervals(loaded.index_snapshots, ids, index_code="IDX2", as_of=load)
    assert by_member["CCC"] in idx2["instrument_id"].to_pylist()

    # prices: every loaded row resolves to its member's instrument
    resolved = resolve_prices(loaded.prices, ids, as_of=load, precedence=())
    assert resolved.num_rows == loaded.prices.num_rows
    member_of = {tok(m + suffix): m for m, suffix in
                 [("AAA", " UN Equity"), ("BBB", " UW Equity"), ("DDD", " UQ Equity"),
                  ("FFF", " UN Equity")]}  # fmt: skip
    expected = sorted(
        (by_member[member_of[s]], d)
        for s, d in zip(
            loaded.prices["source_symbol"].to_pylist(),
            loaded.prices["valid_date"].to_pylist(),
            strict=True,
        )
    )
    assert sorted(zip(resolved["instrument_id"].to_pylist(),
                      resolved["session_date"].to_pylist(), strict=True)) == expected  # fmt: skip
    # labels stay under the export's source; a mapping row's id_value is a token, not a label
    labels = rows_of(ids, id_scheme="export_member_id")
    assert {r["source_code"] for r in labels} == {"private_history"}
    # every mapped member keeps its labels, the dead one included: dated to its life (chantier 4),
    # never open-ended from the export date next to a reuse of its ticker
    assert {r["instrument_id"] for r in labels} == set(by_member.values())
    bbb_ticker = rows_of(ids, instrument_id=by_member["BBB"], id_scheme="ticker")
    bbb_life = mapping_rows_of(ids, by_member["BBB"])
    assert [(r["id_value"], r["valid_date"], r["valid_to"]) for r in bbb_ticker] == [
        ("BBBQ", bbb_life[0], bbb_life[1])
    ]
    assert bbb_life[1] is not None
    symbols = pc.equal(ids["id_scheme"], "source_symbol")
    assert all(
        v.startswith("private_history:t_") for v in ids.filter(symbols)["id_value"].to_pylist()
    )


def test_observation_input_schema_extends_raw_symbol_schema():
    assert OBSERVATION_INPUT_SCHEMA.names[: len(RAW_SYMBOL_SCHEMA)] == RAW_SYMBOL_SCHEMA.names
    assert "source_code" in OBSERVATION_INPUT_SCHEMA.names


# --- review fixes: no splicing, one-sided recycling, OpenFIGI age, private-derived rows ---------


def manual_table(*rows: dict) -> pa.Table:
    base = {"instrument_id": None, "composite_figi": None, "valid_to": None, "link_reason": None}
    return pa.Table.from_pylist([{**base, **r} for r in rows], schema=MANUAL_SCHEMA)


def test_composite_observation_never_lands_on_another_instrument():
    # the manual says HWX is CY over its whole span; its CX observation names another company
    obs = observations(
        ob("massive", "HWX", "composite_figi", CX, date(2016, 11, 1)),
        ob("tiingo", "REAL", "composite_figi", CX, date(2016, 11, 1)),
    )
    sp = spans(
        ("massive", "HWX", date(2005, 1, 3), END), ("tiingo", "REAL", date(2016, 11, 1), END)
    )
    man = manual_table(
        {"source_code": "massive", "source_symbol": "HWX", "composite_figi": CY,
         "valid_date": date(2005, 1, 3)}
    )  # fmt: skip
    first = build(obs, spans=sp, manual=man)
    x, y = instrument_of(first.identifiers, CX), instrument_of(first.identifiers, CY)
    assert x != y
    assert {r["instrument_id"] for r in rows_of(first.identifiers, id_value=CX)} == {x}
    assert first.labels_left_out.to_pylist() == [
        {"source_code": "massive", "source_symbol": "HWX", "reason": "manual_override",
         "rows": 1}
    ]  # fmt: skip
    published = first.identifiers
    for k, again in enumerate((None, man, man.slice(0, 0)), start=1):
        nxt = build(obs, spans=sp, existing=published, manual=again,
                    load_time=LOAD + timedelta(days=k))  # fmt: skip
        assert nxt.minted == ()
        published = pa.concat_tables([published, nxt.identifiers])
        assert instrument_of(published, CX) == x
        m = symbol_mappings(published)
        expected = x if again is not None and again.num_rows == 0 else y
        assert resolve(m, "massive:HWX", date(2020, 1, 2)) == expected


def test_composite_outside_the_span_is_left_out_and_never_minted():
    obs = observations(
        ob("massive", "ABC", "composite_figi", CX, date(2005, 1, 3), date(2010, 7, 1)),
        ob("massive", "ABC", "composite_figi", CY, date(2012, 3, 1)),
    )
    sp = spans(("massive", "ABC", date(2011, 1, 3), END))
    first = build(obs, spans=sp)
    assert len(first.minted) == 1 and CX not in first.identifiers["id_value"].to_pylist()
    assert [r["reason"] for r in first.labels_left_out.to_pylist()] == ["composite_not_mapped"]
    old = observations(ob("tiingo", "OLDX", "composite_figi", CX, date(2005, 1, 3)))
    second = build(
        pa.concat_tables([obs, old]),
        spans=pa.concat_tables(
            [sp, spans(("tiingo", "OLDX", date(2005, 1, 3), date(2010, 6, 30)))]
        ),
        existing=first.identifiers,
        load_time=LATER,
    )
    published = pa.concat_tables([first.identifiers, second.identifiers])
    assert instrument_of(published, CX) != instrument_of(published, CY)


def test_recycled_symbol_with_a_composite_on_one_side_only():
    sp = spans(("massive", "ABC", date(2005, 1, 3), END))
    # composite known for the first holder only
    first_only = observations(
        ob("massive", "ABC", "composite_figi", CX, date(2005, 1, 3), date(2010, 7, 1)),
        ob("massive", "ABC", "ticker", "ABC", date(2005, 1, 3), date(2010, 7, 1)),
        ob("massive", "ABC", "ticker", "ABC", date(2012, 3, 1)),
    )
    result = build(first_only, spans=sp)
    rows = mapping_rows(result, "massive:ABC")
    assert [(r["valid_date"], r["valid_to"]) for r in rows] == [
        (date(2005, 1, 3), date(2010, 7, 1))
    ]
    assert report(result.unresolved)[("massive", "ABC")]["reason"] == "uncovered_span"
    assert resolve(symbol_mappings(result.identifiers), "massive:ABC", date(2020, 1, 2)) is None
    # the second holder's ticker is not given to the first holder: counted, left out
    assert result.labels_left_out.to_pylist() == [
        {"source_code": "massive", "source_symbol": "ABC", "reason": "outside_windows", "rows": 1}
    ]
    # composite known for the second holder only
    second_only = observations(
        ob("massive", "ABC", "ticker", "ABC", date(2005, 1, 3), date(2010, 7, 1)),
        ob("massive", "ABC", "composite_figi", CY, date(2012, 3, 1)),
    )
    result = build(second_only, spans=sp)
    rows = mapping_rows(result, "massive:ABC")
    assert [(r["valid_date"], r["valid_to"]) for r in rows] == [
        (date(2012, 3, 1), END + timedelta(days=1))
    ]
    assert report(result.unresolved)[("massive", "ABC")]["reason"] == "uncovered_span"


def test_label_overlapping_several_windows_is_reported():
    obs, sp = recycled_inputs()
    obs = pa.concat_tables(
        [obs, observations(ob("massive", "ABC", "isin", "XS0000000AA7", date(2009, 1, 2)))]
    )
    result = build(obs, spans=sp)
    assert result.labels_left_out.to_pylist() == [
        {"source_code": "massive", "source_symbol": "ABC", "reason": "several_windows", "rows": 1}
    ]


def openfigi_one(series: list[tuple[str, str]], composite: str = CX, ticker: str = "ZZZ"):
    entry = {"figi": composite, "compositeFIGI": composite, "ticker": ticker, "exchCode": "US"}
    return figi_results(series, [{"data": [entry]} for _ in series])


def test_openfigi_composite_shared_or_stale_is_not_mapped():
    both = [("private_history", "t_dead"), ("private_history", "t_live")]
    sp = spans(
        ("private_history", "t_dead", date(2001, 1, 2), date(2008, 9, 15)),
        ("private_history", "t_live", date(2015, 1, 2), END),
    )
    result = build(None, openfigi_one(both), spans=sp)
    assert {k: r["reason"] for k, r in report(result.ambiguous).items()} == dict.fromkeys(
        both, "openfigi_shared"
    )
    assert result.identifiers.num_rows == 0
    # alone, the dead series is too old for a present-time answer; the live one maps
    for sym, reason in (("t_dead", "openfigi_stale"), ("t_live", None)):
        result = build(None, openfigi_one([("private_history", sym)]), spans=sp)
        got = report(result.ambiguous).get(("private_history", sym))
        assert (got["reason"] if got else None) == reason
    # the age is a parameter
    result = build(
        None, openfigi_one([("private_history", "t_dead")]), spans=sp, max_openfigi_age_days=10**5
    )
    assert mapping_rows(result, "private_history:t_dead")


def test_derived_labels_under_openfigi_for_a_file_source():
    obs = observations(ob("my_export", "t_live", "ticker", "LIVE", END))
    sp = spans(("my_export", "t_live", date(2015, 1, 2), END))
    ids = build(obs, openfigi_one([("my_export", "t_live")], ticker="LIVE"), spans=sp)
    rows = ids.identifiers.to_pylist()
    derived = [r for r in rows if r["id_scheme"] in ("figi", "composite_figi")]
    # provenance: what OpenFIGI said is OpenFIGI's, even for a file source's series
    assert derived and {r["source_code"] for r in derived} == {OPENFIGI_SOURCE}
    assert {(r["valid_date"], r["valid_to"]) for r in derived} == {(LOAD.date(), None)}
    # what the export observed stays the export's; the mapping row is the series'
    assert {r["source_code"] for r in rows if r["id_scheme"] == "source_symbol"} == {"my_export"}
    tickers = {(r["id_value"], r["source_code"]) for r in rows if r["id_scheme"] == "ticker"}
    assert tickers == {("LIVE", "my_export"), ("LIVE", OPENFIGI_SOURCE)}


def test_load_time_must_follow_existing():
    obs, sp = recycled_inputs()
    first = build(obs, spans=sp)
    for when in (LOAD, LOAD - timedelta(seconds=1)):
        with pytest.raises(ValueError, match="after every known_at"):
            build(obs, spans=sp, existing=first.identifiers, load_time=when)


def test_run_without_spans_keeps_the_published_window():
    obs = observations(ob("massive", "Q", "composite_figi", CX, date(2010, 1, 4)))
    first = build(obs, spans=spans(("massive", "Q", date(2010, 1, 4), date(2015, 6, 30))))
    second = build(obs, existing=first.identifiers, load_time=LATER)
    assert not mapping_rows(second, "massive:Q")  # nothing rewritten, nothing closed
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "massive:Q", date(2016, 1, 4)) is None
    assert resolve(m, "massive:Q", date(2012, 1, 3)) == instrument_of(first.identifiers, CX)
    # its labels still sit on the published instrument (unchanged: not written again)
    both = pa.concat_tables([first.identifiers, second.identifiers])
    assert instrument_of(both, CX) == instrument_of(first.identifiers, CX)
    assert second.identifiers.num_rows == 0


def test_link_issuers_needs_as_of_and_is_idempotent():
    obs, sp, sec = issuer_inputs()
    ids = build(obs, spans=sp).identifiers
    with pytest.raises(TypeError):
        link_issuers(ids, sec, load_time=LATER)  # as_of is required
    a = link_issuers(ids, sec, load_time=LATER, as_of=END)
    # fed back at the same load_time, or later: nothing new, no duplicate key
    assert link_issuers(a, sec, load_time=LATER, as_of=END).num_rows == a.num_rows
    l3 = LATER + timedelta(days=1)
    b = link_issuers(a, sec, load_time=l3, as_of=END)
    assert b.num_rows == a.num_rows
    # a changed CIK closes the published row and adds the new one
    moved = pa.table({"cik": [320193, 999], "ticker": ["LIV", "NEWT"]})
    l4 = l3 + timedelta(days=1)
    c = link_issuers(b, moved, load_time=l4, as_of=END)
    conform(INSTRUMENT_IDENTIFIERS, c, now=l4)
    now = latest(c, INSTRUMENT_IDENTIFIERS.natural_key)
    live = {
        r["id_value"]
        for r in rows_of(now, id_scheme="cik", instrument_id=instrument_of(ids, CX))
        if r["valid_to"] is None
    }
    assert live == {"0000000999"}
    with pytest.raises(ValueError, match="after the published cik row"):
        link_issuers(c, sec, load_time=l4, as_of=END)


# --- fix round 2: claims across runs, staleness from data, present-time answers ----------------


def test_openfigi_claims_span_runs_and_manual_targets():
    # run 1 maps OLDT to CX from OpenFIGI; run 2 sees NEWT answered CX alone
    one = build(
        None,
        openfigi_one([("tiingo", "OLDT")]),
        spans=spans(("tiingo", "OLDT", date(2005, 1, 3), END)),
    )
    assert mapping_rows(one, "tiingo:OLDT")
    two = build(
        None,
        openfigi_one([("tiingo", "NEWT")]),
        spans=spans(("tiingo", "NEWT", date(2012, 1, 3), END)),
        existing=one.identifiers,
        load_time=LATER,
    )
    assert report(two.ambiguous)[("tiingo", "NEWT")]["reason"] == "openfigi_shared"
    assert not mapping_rows(two, "tiingo:NEWT")
    # a manual target claims its composite too
    man = manual_table(
        {"source_code": "tiingo", "source_symbol": "OLDT", "composite_figi": CX,
         "valid_date": date(2005, 1, 3), "valid_to": date(2010, 1, 4)}
    )  # fmt: skip
    sp = spans(
        ("tiingo", "OLDT", date(2005, 1, 3), date(2010, 1, 3)),
        ("tiingo", "NEWT", date(2005, 1, 3), END),
    )
    result = build(None, openfigi_one([("tiingo", "NEWT")]), spans=sp, manual=man)
    assert report(result.ambiguous)[("tiingo", "NEWT")]["reason"] == "openfigi_shared"
    assert mapping_rows(result, "tiingo:OLDT") and not mapping_rows(result, "tiingo:NEWT")


def test_staleness_comes_from_data_never_the_export_date():
    log = pa.table(
        {
            "source_code": ["private_history"],
            "source_symbol": ["t_dead"],
            "requested_from": [date(2001, 1, 2)],
            "requested_to": [END],  # the export date
            "returned_from": pa.array([None], pa.date32()),
            "returned_to": pa.array([None], pa.date32()),
        }
    )
    obs = observations(ob("private_history", "t_dead", "ticker", "ZZZ", END))
    figi = openfigi_one([("private_history", "t_dead")])
    # no prices, no snapshots: no span, never mapped from the export date
    result = build(obs, figi, spans=spans_from_fetch_log(log))
    assert report(result.unresolved)[("private_history", "t_dead")]["reason"] == "no_span"
    # snapshots ending 2008: the OpenFIGI answer (today's holder of the ticker) is stale
    snaps = pa.table(
        {
            "source_code": ["private_history"] * 2,
            "source_symbol": ["t_dead"] * 2,
            "valid_date": [date(2001, 1, 31), date(2008, 9, 30)],
        }
    )
    result = build(obs, figi, spans=spans_from_fetch_log(log, snapshots=snaps))
    assert report(result.ambiguous)[("private_history", "t_dead")]["reason"] == "openfigi_stale"
    assert result.identifiers.num_rows == 0
    # an export-dated composite observation without a span is not mapped either
    alone = observations(ob("private_history", "t_x", "composite_figi", CX, END))
    assert report(build(alone).unresolved)[("private_history", "t_x")]["reason"] == "no_span"


def test_undated_composite_observation_is_a_present_time_answer():
    sp = spans(("massive", "OLD", date(2001, 1, 2), date(2008, 9, 15)))
    obs = observations(ob("massive", "OLD", "composite_figi", CX))
    assert report(build(obs, spans=sp).ambiguous)[("massive", "OLD")]["reason"] == "openfigi_stale"
    shared = observations(
        ob("massive", "A1", "composite_figi", CY), ob("massive", "A2", "composite_figi", CY)
    )
    sp = spans(("massive", "A1", date(2010, 1, 4), END), ("massive", "A2", date(2010, 1, 4), END))
    got = report(build(shared, spans=sp).ambiguous)
    assert {k: r["reason"] for k, r in got.items()} == {
        ("massive", "A1"): "openfigi_shared",
        ("massive", "A2"): "openfigi_shared",
    }
    # a dated observation is not present-time
    dated = observations(ob("massive", "OLD", "composite_figi", CX, date(2001, 1, 2)))
    sp = spans(("massive", "OLD", date(2001, 1, 2), date(2008, 9, 15)))
    assert mapping_rows(build(dated, spans=sp), "massive:OLD")


def test_openfigi_rows_not_repeated_and_changed_answer_not_applied():
    sp = spans(("tiingo", "LIVE", date(2005, 1, 3), END))
    one = build(None, openfigi_one([("tiingo", "LIVE")]), spans=sp)
    derived = {
        r["id_scheme"] for r in one.identifiers.to_pylist() if r["source_code"] == "openfigi"
    }
    assert derived == {"composite_figi", "figi", "ticker"}
    two = build(
        None, openfigi_one([("tiingo", "LIVE")]), spans=sp, existing=one.identifiers,
        load_time=LATER,
    )  # fmt: skip
    assert "openfigi" not in two.identifiers["source_code"].to_pylist()  # nothing new to say
    published = pa.concat_tables([one.identifiers, two.identifiers])
    three = build(
        None, openfigi_one([("tiingo", "LIVE")], composite=CY), spans=sp, existing=published,
        load_time=LATER + timedelta(days=1),
    )  # fmt: skip
    assert report(three.ambiguous)[("tiingo", "LIVE")]["reason"] == "openfigi_changed"
    assert three.minted == () and CY not in three.identifiers["id_value"].to_pylist()
    m = symbol_mappings(pa.concat_tables([published, three.identifiers]))
    assert resolve(m, "tiingo:LIVE", date(2020, 1, 2)) == instrument_of(one.identifiers, CX)


def test_manual_override_drops_the_series_observed_labels():
    obs = observations(
        ob("private_history", "t_x", "composite_figi", CX, END),
        ob("private_history", "t_x", "share_class_figi", "BBG001SHRX01", END),
        ob("private_history", "t_x", "ticker", "XXX", END),
    )
    sp = spans(("private_history", "t_x", date(2005, 1, 3), END))
    man = manual_table(
        {"source_code": "private_history", "source_symbol": "t_x", "composite_figi": CY,
         "valid_date": date(2005, 1, 3)}
    )  # fmt: skip
    result = build(obs, spans=sp, manual=man)
    y = instrument_of(result.identifiers, CY)
    schemes = {r["id_scheme"] for r in result.identifiers.to_pylist() if r["instrument_id"] == y}
    assert schemes == {"source_symbol", "composite_figi"}
    assert result.labels_left_out.to_pylist() == [
        {"source_code": "private_history", "source_symbol": "t_x", "reason": "manual_override",
         "rows": 3}
    ]  # fmt: skip


def test_manual_series_keeps_its_labels_when_its_composite_agrees():
    # a reviewed venue cut: the series is CX over two manual windows; the file observes CX too,
    # so its labels describe the reviewed instrument and are attached to it
    obs = observations(
        ob("private_history", "t_x", "composite_figi", CX, END),
        ob("private_history", "t_x", "share_class_figi", "BBG001SHRX01", END),
        ob("private_history", "t_x", "ticker", "XXX", END),
    )
    sp = spans(("private_history", "t_x", date(2005, 1, 3), END))
    man = manual_table(
        {"source_code": "private_history", "source_symbol": "t_x", "composite_figi": CX,
         "valid_date": date(2005, 1, 3), "valid_to": date(2012, 6, 1)},
        {"source_code": "private_history", "source_symbol": "t_x", "composite_figi": CX,
         "valid_date": date(2012, 6, 1)},
    )  # fmt: skip
    result = build(obs, spans=sp, manual=man)
    x = instrument_of(result.identifiers, CX)
    tickers = rows_of(result.identifiers, id_scheme="ticker")
    assert [(r["instrument_id"], r["id_value"], r["source_code"]) for r in tickers] == [
        (x, "XXX", "private_history")
    ]
    assert {r["id_scheme"] for r in rows_of(result.identifiers, instrument_id=x)} >= {
        "ticker",
        "share_class_figi",
        "composite_figi",
        "source_symbol",
    }
    assert result.labels_left_out.num_rows == 0


def test_manual_split_series_labels_go_to_the_instrument_its_composite_names():
    # the review cuts the series between two instruments; the file's composite names the second:
    # every label goes there, none on the first
    obs = observations(
        ob("private_history", "t_x", "composite_figi", CY, END),
        ob("private_history", "t_x", "ticker", "YYY", END),
    )
    sp = spans(("private_history", "t_x", date(2005, 1, 3), END))
    man = manual_table(
        {"source_code": "private_history", "source_symbol": "t_x", "composite_figi": CX,
         "valid_date": date(2005, 1, 3), "valid_to": date(2012, 6, 1)},
        {"source_code": "private_history", "source_symbol": "t_x", "composite_figi": CY,
         "valid_date": date(2012, 6, 1)},
    )  # fmt: skip
    result = build(obs, spans=sp, manual=man)
    x, y = instrument_of(result.identifiers, CX), instrument_of(result.identifiers, CY)
    assert [r["instrument_id"] for r in rows_of(result.identifiers, id_scheme="ticker")] == [y]
    assert not rows_of(result.identifiers, id_scheme="ticker", instrument_id=x)


def test_cik_link_under_sec_for_a_file_only_instrument():
    obs, sp, sec = issuer_inputs()
    ids = build(obs, spans=sp).identifiers
    linked = link_issuers(ids, sec, load_time=LATER, as_of=END)
    live = instrument_of(ids, CL)  # known only through the file source's token
    assert {r["source_code"] for r in rows_of(ids, instrument_id=live)} == {"private_history"}
    assert {(r["id_value"], r["source_code"]) for r in rows_of(
        linked, id_scheme="cik", instrument_id=live
    )} == {("0000320193", SEC_SOURCE)}  # fmt: skip


def test_one_composite_twice_on_a_symbol_keeps_the_gap():
    sp = spans(("massive", "ABC", date(2005, 1, 3), END))
    gap = observations(
        ob("massive", "ABC", "composite_figi", CX, date(2005, 1, 3), date(2010, 7, 1)),
        ob("massive", "ABC", "composite_figi", CX, date(2015, 1, 2)),
    )
    result = build(gap, spans=sp)
    x = instrument_of(result.identifiers, CX)
    rows = mapping_rows(result, "massive:ABC")
    assert [(r["instrument_id"], r["valid_date"], r["valid_to"]) for r in rows] == [
        (x, date(2005, 1, 3), date(2010, 7, 1)),
        (x, date(2015, 1, 2), END + timedelta(days=1)),
    ]
    assert report(result.unresolved)[("massive", "ABC")]["reason"] == "uncovered_span"
    aba = pa.concat_tables(
        [
            gap,
            observations(
                ob("massive", "ABC", "composite_figi", CY, date(2010, 7, 1), date(2015, 1, 2))
            ),
        ]
    )
    result = build(aba, spans=sp)
    m = symbol_mappings(result.identifiers)
    x, y = instrument_of(result.identifiers, CX), instrument_of(result.identifiers, CY)
    assert [
        resolve(m, "massive:ABC", d) for d in (date(2008, 1, 2), date(2012, 1, 3), date(2020, 1, 2))
    ] == [x, y, x]
    assert result.unresolved.num_rows == 0 and result.ambiguous.num_rows == 0


# --- fix round 3: present-time answers never rewrite published windows -------------------------


def recycled_published():
    obs = observations(
        ob("massive", "ABC", "composite_figi", CX, date(2005, 1, 3), date(2010, 1, 4)),
        ob("massive", "ABC", "composite_figi", CY, date(2012, 1, 3)),
    )
    sp = spans(("massive", "ABC", date(2005, 1, 3), END))
    return build(obs, spans=sp), sp


def test_present_time_answer_never_splices_published_windows():
    first, sp = recycled_published()
    x, y = instrument_of(first.identifiers, CX), instrument_of(first.identifiers, CY)
    # K1: a third composite with two published windows: reported, nothing changes, no crash
    figi = figi_results([("massive", "ABC")], [{"data": [{"figi": CV, "compositeFIGI": CV}]}])
    second = build(None, figi, spans=sp, existing=first.identifiers, load_time=LATER)
    assert report(second.ambiguous)[("massive", "ABC")]["reason"] == "openfigi_changed"
    assert second.minted == () and not mapping_rows(second, "massive:ABC")
    # K2: an answer naming the newest published instrument never re-dates it from 2005
    figi = figi_results([("massive", "ABC")], [{"data": [{"figi": CY, "compositeFIGI": CY}]}])
    longer = spans(("massive", "ABC", date(2005, 1, 3), END + timedelta(days=10)))
    second = build(None, figi, spans=longer, existing=first.identifiers, load_time=LATER)
    rows = mapping_rows(second, "massive:ABC")
    assert [(r["instrument_id"], r["valid_date"], r["valid_to"]) for r in rows] == [
        (y, date(2012, 1, 3), END + timedelta(days=11))  # only the end grows
    ]
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert [resolve(m, "massive:ABC", d) for d in (date(2008, 1, 2), date(2011, 1, 3))] == [x, None]
    # an answer naming the older published instrument: reported, nothing changes
    figi = figi_results([("massive", "ABC")], [{"data": [{"figi": CX, "compositeFIGI": CX}]}])
    second = build(None, figi, spans=sp, existing=first.identifiers, load_time=LATER)
    assert report(second.ambiguous)[("massive", "ABC")]["reason"] == "openfigi_changed"
    assert not mapping_rows(second, "massive:ABC")


def test_stale_answer_never_withdraws_a_published_mapping():
    sp = spans(("tiingo", "DEAD", date(2005, 1, 3), END))
    figi = openfigi_one([("tiingo", "DEAD")])
    first = build(None, figi, spans=sp)
    later = LOAD + timedelta(days=60)  # 31+ days after the span end
    second = build(None, figi, spans=sp, existing=first.identifiers, load_time=later)
    assert report(second.ambiguous)[("tiingo", "DEAD")]["reason"] == "openfigi_stale"
    assert not mapping_rows(second, "tiingo:DEAD")  # nothing closed, nothing re-emitted
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "tiingo:DEAD", date(2010, 1, 4)) == instrument_of(first.identifiers, CX)
    # a newcomer claiming the same composite: the published series stays, the newcomer is out
    both = openfigi_one([("tiingo", "DEAD"), ("tiingo", "NEW")])
    sp2 = spans(("tiingo", "DEAD", date(2005, 1, 3), END), ("tiingo", "NEW", date(2012, 1, 3), END))
    second = build(None, both, spans=sp2, existing=first.identifiers, load_time=LATER)
    assert {k[1]: r["reason"] for k, r in report(second.ambiguous).items()} == {
        "DEAD": "openfigi_shared",
        "NEW": "openfigi_shared",
    }
    assert not mapping_rows(second, "tiingo:DEAD") and not mapping_rows(second, "tiingo:NEW")


def test_kept_window_reports_the_span_it_does_not_cover():
    first = build(
        None,
        openfigi_one([("tiingo", "LIVE")]),
        spans=spans(("tiingo", "LIVE", date(2005, 1, 3), END)),
    )
    longer = spans(("tiingo", "LIVE", date(2005, 1, 3), END + timedelta(days=20)))
    second = build(None, None, spans=longer, existing=first.identifiers, load_time=LATER)
    assert report(second.unresolved)[("tiingo", "LIVE")]["reason"] == "uncovered_span"
    assert not mapping_rows(second, "tiingo:LIVE")


def test_openfigi_rows_of_an_undeclared_source_go_under_openfigi():
    sp = spans(("history2", "tok", date(2005, 1, 3), END))
    for sources in (SOURCES, {**SOURCES, "history2": None}):
        result = build(None, openfigi_one([("history2", "tok")]), spans=sp, sources=sources)
        derived = [r for r in result.identifiers.to_pylist() if r["id_scheme"] != "source_symbol"]
        assert derived and {r["source_code"] for r in derived} == {OPENFIGI_SOURCE}


def test_cik_link_ignores_closed_series_and_never_doubles():
    private = observations(
        ob("private_history", "t1", "composite_figi", CX, END),
        ob("private_history", "t1", "ticker", "LIV", END),
    )
    dead = observations(
        ob("tiingo", "OLD", "composite_figi", CX, date(2005, 1, 3), date(2010, 1, 4))
    )
    sp = spans(
        ("private_history", "t1", date(2005, 1, 3), END),
        ("tiingo", "OLD", date(2005, 1, 3), date(2010, 1, 3)),
    )
    ids = build(pa.concat_tables([private, dead]), spans=sp).identifiers
    sec = pa.table({"cik": [1], "ticker": ["LIV"]})
    linked = link_issuers(ids, sec, load_time=LATER, as_of=END)
    assert {r["source_code"] for r in rows_of(linked, id_scheme="cik")} == {SEC_SOURCE}
    # another series carrying the instrument never leaves two open CIKs
    massive = build(
        observations(ob("massive", "LIV", "composite_figi", CX, date(2005, 1, 3))),
        spans=spans(("massive", "LIV", date(2005, 1, 3), END)),
        existing=linked,
        load_time=LATER + timedelta(days=1),
    )
    both = pa.concat_tables([linked, massive.identifiers])
    again = link_issuers(both, sec, load_time=LATER + timedelta(days=2), as_of=END)
    assert again.num_rows == both.num_rows  # same CIK: nothing new
    moved = link_issuers(
        both,
        pa.table({"cik": [7], "ticker": ["LIV"]}),
        load_time=LATER + timedelta(days=2),
        as_of=END,
    )
    now = latest(moved, INSTRUMENT_IDENTIFIERS.natural_key)
    open_ciks = [
        r["id_value"]
        for r in rows_of(now, id_scheme="cik")
        if r["valid_to"] is None or r["valid_to"] > r["valid_date"]
    ]
    assert open_ciks == ["0000000007"]


def test_export_composite_change_moves_the_span_and_is_reported():
    sp = spans(("private_history", "t1", date(2005, 1, 3), END))
    first = build(
        observations(ob("private_history", "t1", "composite_figi", CX, END),
                     ob("private_history", "t1", "export_member_id", "SYN UN Equity", END)),
        spans=sp,
    )  # fmt: skip
    assert first.changed.num_rows == 0
    second = build(
        observations(ob("private_history", "t1", "composite_figi", CY, END)),
        spans=sp,
        existing=first.identifiers,
        load_time=LATER,
    )
    assert second.changed.to_pylist() == [
        {"source_code": "private_history", "source_symbol": "t1",
         "reason": "export_composite_changed", "candidates": 1}
    ]  # fmt: skip
    assert second.changed.schema == REPORT_SCHEMA
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "private_history:t1", date(2010, 1, 4)) == instrument_of(
        second.identifiers, CY
    )
    # an unchanged export reports nothing
    third = build(
        observations(ob("private_history", "t1", "composite_figi", CY, END)),
        spans=sp,
        existing=pa.concat_tables([first.identifiers, second.identifiers]),
        load_time=LATER + timedelta(days=1),
    )
    assert third.changed.num_rows == 0


# --- round 5: published windows survive ambiguous answers; every move reported -----------------


def two_composites(series: tuple[str, str], first: str, second: str) -> pa.Table:
    entries = [{"figi": c, "compositeFIGI": c, "ticker": "ZZZ", "exchCode": "US"}
               for c in (first, second)]  # fmt: skip
    return figi_results([series], [{"data": entries}])


def open_mapping_rows(tables: list[pa.Table], value: str) -> list[tuple]:
    now = latest(pa.concat_tables(tables), INSTRUMENT_IDENTIFIERS.natural_key)
    return sorted(
        (r["valid_date"], r["valid_to"])
        for r in rows_of(now, id_scheme="source_symbol", id_value=value)
        if r["valid_to"] is None or r["valid_to"] > r["valid_date"]
    )


@pytest.mark.parametrize("answer", [(CX, CY), (CY, CV)])
def test_several_openfigi_composites_keep_the_published_mapping(answer):
    sp = spans(("tiingo", "LIVE", date(2005, 1, 3), END))
    first = build(None, openfigi_one([("tiingo", "LIVE")]), spans=sp)
    second = build(
        None, two_composites(("tiingo", "LIVE"), *answer), spans=sp,
        existing=first.identifiers, load_time=LATER,
    )  # fmt: skip
    got = report(second.ambiguous)[("tiingo", "LIVE")]
    assert (got["reason"], got["candidates"]) == (AMBIGUOUS_SEVERAL_COMPOSITES, 2)
    assert second.identifiers.num_rows == 0 and second.minted == ()  # nothing closed or minted
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "tiingo:LIVE", date(2010, 1, 4)) == instrument_of(first.identifiers, CX)


def test_two_undated_composites_keep_the_published_dated_mapping():
    sp = spans(("massive", "ABC", date(2005, 1, 3), END))
    first = build(
        observations(ob("massive", "ABC", "composite_figi", CX, date(2005, 1, 3))), spans=sp
    )
    both = observations(
        ob("massive", "ABC", "composite_figi", CX), ob("massive", "ABC", "composite_figi", CY)
    )
    second = build(both, spans=sp, existing=first.identifiers, load_time=LATER)
    assert report(second.ambiguous)[("massive", "ABC")]["reason"] == AMBIGUOUS_SEVERAL_COMPOSITES
    assert not mapping_rows(second, "massive:ABC") and second.minted == ()
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "massive:ABC", date(2010, 1, 4)) == instrument_of(first.identifiers, CX)


def test_export_token_keeps_its_mapping_when_openfigi_gives_two_composites():
    sp = spans(("private_history", "t1", date(2005, 1, 3), END))
    first = build(observations(ob("private_history", "t1", "composite_figi", CX, END)), spans=sp)
    second = build(
        None, two_composites(("private_history", "t1"), CX, CY), spans=sp,
        existing=first.identifiers, load_time=LATER,
    )  # fmt: skip
    key = ("private_history", "t1")
    assert report(second.ambiguous)[key]["reason"] == AMBIGUOUS_SEVERAL_COMPOSITES
    assert second.identifiers.num_rows == 0
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "private_history:t1", date(2010, 1, 4)) == instrument_of(
        first.identifiers, CX
    )


def test_unresolved_answer_keeps_the_published_mapping():
    sp = spans(("massive", "ABC", date(2005, 1, 3), END))
    first = build(
        observations(ob("massive", "ABC", "composite_figi", CX, date(2005, 1, 3))), spans=sp
    )
    x = instrument_of(first.identifiers, CX)
    # outside_span: the only candidate starts after the span ends
    after = observations(ob("massive", "ABC", "composite_figi", CY, END + timedelta(days=30)))
    second = build(after, spans=sp, existing=first.identifiers, load_time=LATER)
    assert report(second.unresolved)[("massive", "ABC")]["reason"] == "outside_span"
    assert not mapping_rows(second, "massive:ABC") and second.minted == ()
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "massive:ABC", date(2010, 1, 4)) == x
    # no_span: a span row without a first date and an observation with only an end
    ended = observations(ob("massive", "ABC", "composite_figi", CY, None, date(2020, 1, 2)))
    second = build(
        ended, spans=spans(("massive", "ABC", None, END)), existing=first.identifiers,
        load_time=LATER,
    )  # fmt: skip
    assert report(second.unresolved)[("massive", "ABC")]["reason"] == UNRESOLVED_NO_SPAN
    assert not mapping_rows(second, "massive:ABC")
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "massive:ABC", date(2010, 1, 4)) == x


def test_dated_move_of_any_source_is_reported():
    sp = spans(("massive", "ABC", date(2005, 1, 3), END))
    first = build(
        observations(ob("massive", "ABC", "composite_figi", CX, date(2005, 1, 3))), spans=sp
    )
    assert first.changed.num_rows == 0
    moved = observations(ob("massive", "ABC", "composite_figi", CY, date(2005, 1, 3)))
    second = build(moved, spans=sp, existing=first.identifiers, load_time=LATER)
    assert second.changed.to_pylist() == [
        {"source_code": "massive", "source_symbol": "ABC", "reason": CHANGED_COMPOSITE,
         "candidates": 1}
    ]  # fmt: skip
    assert CHANGED_COMPOSITE == "composite_changed"
    published = pa.concat_tables([first.identifiers, second.identifiers])
    m = symbol_mappings(published)
    assert resolve(m, "massive:ABC", date(2010, 1, 4)) == instrument_of(second.identifiers, CY)
    third = build(moved, spans=sp, existing=published, load_time=LATER + timedelta(days=1))
    assert third.changed.num_rows == 0  # unchanged: nothing to report


def test_swapped_windows_are_reported_as_moves():
    first, sp = recycled_published()  # CX 2005-2010, CY 2012-
    swapped = observations(
        ob("massive", "ABC", "composite_figi", CY, date(2005, 1, 3), date(2010, 1, 4)),
        ob("massive", "ABC", "composite_figi", CX, date(2012, 1, 3)),
    )
    second = build(swapped, spans=sp, existing=first.identifiers, load_time=LATER)
    got = report(second.changed)[("massive", "ABC")]
    assert (got["reason"], got["candidates"]) == (CHANGED_COMPOSITE, 2)


def test_window_closed_by_a_dated_end_is_not_stretched():
    sp = spans(("massive", "ABC", date(2005, 1, 3), END))
    dated = observations(
        ob("massive", "ABC", "composite_figi", CY, date(2012, 1, 3), date(2015, 1, 2))
    )
    first = build(dated, spans=sp)
    y = instrument_of(first.identifiers, CY)
    second = build(
        None, openfigi_one([("massive", "ABC")], composite=CY), spans=sp,
        existing=first.identifiers, load_time=LATER,
    )  # fmt: skip
    assert report(second.ambiguous)[("massive", "ABC")]["reason"] == AMBIGUOUS_WINDOW_CLOSED
    assert AMBIGUOUS_WINDOW_CLOSED == "window_closed"
    assert second.identifiers.num_rows == 0  # no mapping row, no present-time label
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "massive:ABC", date(2014, 1, 3)) == y
    assert resolve(m, "massive:ABC", date(2020, 1, 3)) is None
    # a dated end later than the previous span end caps the extension
    capped = observations(
        ob("massive", "CAP", "composite_figi", CX, date(2012, 1, 3), date(2024, 6, 10))
    )
    first = build(capped, spans=spans(("massive", "CAP", date(2012, 1, 3), END)))
    assert open_mapping_rows([first.identifiers], "massive:CAP") == [
        (date(2012, 1, 3), END + timedelta(days=1))
    ]
    second = build(
        None, openfigi_one([("massive", "CAP")]),
        spans=spans(("massive", "CAP", date(2012, 1, 3), date(2024, 6, 28))),
        existing=first.identifiers, load_time=datetime(2024, 7, 1, 8, 0, tzinfo=UTC),
    )  # fmt: skip
    assert open_mapping_rows([first.identifiers, second.identifiers], "massive:CAP") == [
        (date(2012, 1, 3), date(2024, 6, 10))
    ]
    assert report(second.ambiguous)[("massive", "CAP")]["reason"] == AMBIGUOUS_WINDOW_CLOSED


def test_span_without_dates_never_opens_or_hides_a_kept_window():
    sp = spans(("tiingo", "LIVE", date(2005, 1, 3), END))
    figi = openfigi_one([("tiingo", "LIVE")])
    first = build(None, figi, spans=sp)
    window = [(date(2005, 1, 3), END + timedelta(days=1))]
    # no last_date: the window is never extended (nor rewritten open-ended)
    no_last = spans(("tiingo", "LIVE", date(2005, 1, 3), None))
    second = build(None, figi, spans=no_last, existing=first.identifiers, load_time=LATER)
    assert not mapping_rows(second, "tiingo:LIVE")
    assert open_mapping_rows([first.identifiers, second.identifiers], "tiingo:LIVE") == window
    # no first_date on a kept series: reported no_span
    no_first = spans(("tiingo", "LIVE", None, END))
    second = build(None, figi, spans=no_first, existing=first.identifiers, load_time=LATER)
    assert report(second.unresolved)[("tiingo", "LIVE")]["reason"] == UNRESOLVED_NO_SPAN
    assert open_mapping_rows([first.identifiers, second.identifiers], "tiingo:LIVE") == window


def test_extended_row_keeps_its_link_reason_next_to_a_sibling():
    sp = spans(("tiingo", "LIVE", date(2005, 1, 3), END))
    first = build(None, openfigi_one([("tiingo", "LIVE")]), spans=sp)
    x = instrument_of(first.identifiers, CX)
    # the published instrument also carries a second composite (a reviewed merge)
    label = rows_of(first.identifiers, id_scheme="composite_figi")[0]
    extra = pa.Table.from_pylist([{**label, "id_value": CY}], schema=first.identifiers.schema)
    existing = pa.concat_tables([first.identifiers, extra])
    longer = spans(
        ("tiingo", "LIVE", date(2005, 1, 3), END + timedelta(days=3)),
        ("tiingo", "LIV2", date(2020, 1, 3), END + timedelta(days=3)),
    )
    second = build(
        observations(ob("tiingo", "LIV2", "composite_figi", CY, date(2020, 1, 3))),
        openfigi_one([("tiingo", "LIVE")]), spans=longer, existing=existing, load_time=LATER,
    )  # fmt: skip
    (live,) = mapping_rows(second, "tiingo:LIVE")
    (liv2,) = mapping_rows(second, "tiingo:LIV2")
    assert live["instrument_id"] == liv2["instrument_id"] == x
    assert live["valid_to"] == END + timedelta(days=4) and live["link_reason"] is None
    assert liv2["link_reason"] == "venue_change"


def open_labels(tables: list[pa.Table], instrument: str) -> set[tuple]:
    now = latest(pa.concat_tables(tables), INSTRUMENT_IDENTIFIERS.natural_key)
    return {
        (r["id_scheme"], r["id_value"])
        for r in rows_of(now, instrument_id=instrument)
        if r["id_scheme"] != "source_symbol"
        and (r["valid_to"] is None or r["valid_to"] > r["valid_date"])
    }


def test_move_closes_the_labels_the_series_left_on_the_old_instrument():
    sp = spans(("private_history", "t1", date(2005, 1, 3), END))

    def export(composite):
        return observations(
            ob("private_history", "t1", "composite_figi", composite, END),
            ob("private_history", "t1", "export_member_id", "SYN UN Equity", END),
            ob("private_history", "t1", "ticker", "SYN", END),
        )

    first = build(export(CX), spans=sp)
    x = instrument_of(first.identifiers, CX)
    second = build(export(CY), spans=sp, existing=first.identifiers, load_time=LATER)
    y = instrument_of(second.identifiers, CY)
    tables = [first.identifiers, second.identifiers]
    assert open_labels(tables, x) == set()  # nothing left open on the instrument it left
    assert open_labels(tables, y) == {
        ("composite_figi", CY), ("export_member_id", "SYN UN Equity"), ("ticker", "SYN")
    }  # fmt: skip
    conform(INSTRUMENT_IDENTIFIERS, pa.concat_tables(tables))
    # the old instrument keeps its id: a later export naming CX again finds it
    third = build(
        export(CX), spans=sp, existing=pa.concat_tables(tables),
        load_time=LATER + timedelta(days=1),
    )  # fmt: skip
    assert third.minted == () and instrument_of(third.identifiers, CX) == x
    # the current ticker follows: only the new instrument can be linked to an issuer
    linked = link_issuers(
        pa.concat_tables(tables), pa.table({"cik": [5], "ticker": ["SYN"]}),
        load_time=LATER + timedelta(days=1), as_of=END,
    )  # fmt: skip
    assert {r["instrument_id"] for r in rows_of(linked, id_scheme="cik")} == {y}


def test_move_leaves_the_labels_of_a_sibling_series():
    sp = spans(
        ("private_history", "t1", date(2005, 1, 3), END),
        ("private_history", "t2", date(2005, 1, 3), END),
    )

    def export(composite):
        return observations(
            ob("private_history", "t1", "composite_figi", composite, END),
            ob("private_history", "t1", "export_member_id", "SYN UN Equity", END),
            ob("private_history", "t1", "ticker", "SYN", END),
            ob("private_history", "t2", "composite_figi", CX, END),
            ob("private_history", "t2", "export_member_id", "SYN UW Equity", END),
            ob("private_history", "t2", "ticker", "SYN", END),
        )

    first = build(export(CX), spans=sp)
    x = instrument_of(first.identifiers, CX)
    second = build(export(CY), spans=sp, existing=first.identifiers, load_time=LATER)
    assert report(second.changed)[("private_history", "t1")]["reason"] == CHANGED_EXPORT_COMPOSITE
    tables = [first.identifiers, second.identifiers]
    conform(INSTRUMENT_IDENTIFIERS, pa.concat_tables(tables))
    # t2 still names the old instrument: its labels stay, t1's member id is closed
    assert open_labels(tables, x) == {
        ("composite_figi", CX), ("export_member_id", "SYN UW Equity"), ("ticker", "SYN")
    }  # fmt: skip
    # a sibling absent from this run's observations keeps everything that may be its own
    only_t1 = observations(
        ob("private_history", "t1", "composite_figi", CY, END),
        ob("private_history", "t1", "export_member_id", "SYN UN Equity", END),
    )
    second = build(only_t1, spans=sp, existing=first.identifiers, load_time=LATER)
    assert open_labels([first.identifiers, second.identifiers], x) == {
        ("composite_figi", CX), ("export_member_id", "SYN UW Equity"), ("ticker", "SYN")
    }  # fmt: skip


def test_changed_cik_closes_the_row_of_a_source_the_instrument_lost():
    sp = spans(("private_history", "t1", date(2005, 1, 3), END))
    private = build(
        observations(ob("private_history", "t1", "composite_figi", CX, END),
                     ob("private_history", "t1", "ticker", "LIV", END)),
        spans=sp,
    )  # fmt: skip
    x = instrument_of(private.identifiers, CX)
    linked = link_issuers(
        private.identifiers, pa.table({"cik": [1], "ticker": ["LIV"]}), load_time=LATER, as_of=END
    )
    assert [r["source_code"] for r in rows_of(linked, id_scheme="cik")] == [SEC_SOURCE]
    # a store linked by the old rule holds the row under the series' own source
    linked = relabel(linked, {SEC_SOURCE: "private_history"}, schemes=("cik",))
    # the token moves away (corrected export); a massive series now carries the instrument
    later = LATER + timedelta(days=1)
    moved = build(
        observations(ob("private_history", "t1", "composite_figi", CY, END),
                     ob("massive", "LIV", "composite_figi", CX, date(2005, 1, 3)),
                     ob("massive", "LIV", "ticker", "LIV", date(2005, 1, 3))),
        spans=combine_spans(sp, spans(("massive", "LIV", date(2005, 1, 3), END))),
        existing=linked, load_time=later,
    )  # fmt: skip
    both = pa.concat_tables([linked, moved.identifiers])
    relinked = link_issuers(
        both, pa.table({"cik": [7], "ticker": ["LIV"]}),
        load_time=later + timedelta(days=1), as_of=END,
    )  # fmt: skip
    now = latest(relinked, INSTRUMENT_IDENTIFIERS.natural_key)
    open_ciks = [
        (r["id_value"], r["source_code"])
        for r in rows_of(now, id_scheme="cik", instrument_id=x)
        if r["valid_to"] is None or r["valid_to"] > r["valid_date"]
    ]
    assert open_ciks == [("0000000007", SEC_SOURCE)]


# --- final review: the label loop over several runs (B5 must-fix) ------------------------------


def runs(*steps):
    """Run build_mapping once per (observations, spans, load_time), each over the identifiers
    published so far; returns (results, every published table)."""
    tables: list[pa.Table] = []
    results = []
    for obs, sp, when in steps:
        existing = pa.concat_tables(tables) if tables else None
        results.append(build(obs, spans=sp, existing=existing, load_time=when))
        tables.append(results[-1].identifiers)
    return results, tables


def left_out(result) -> dict:
    return {
        (r["source_symbol"], r["reason"]): r["rows"] for r in result.labels_left_out.to_pylist()
    }


def test_identical_third_run_never_stretches_a_window_closed_at_a_date():
    dated = observations(
        ob("massive", "ABC", "composite_figi", CX, date(2010, 1, 4), date(2015, 6, 1))
    )
    undated = observations(ob("massive", "ABC", "composite_figi", CX))
    longer = spans(("massive", "ABC", date(2010, 1, 4), date(2024, 6, 28)))
    when = [datetime(2024, 7, d, tzinfo=UTC) for d in (1, 2, 3)]
    results, tables = runs(
        (dated, spans(("massive", "ABC", date(2010, 1, 4), date(2015, 5, 29))), when[0]),
        (undated, longer, when[1]),
        (undated, longer, when[2]),
    )
    x = instrument_of(results[0].identifiers, CX)
    m = symbol_mappings(pa.concat_tables(tables))
    assert resolve(m, "massive:ABC", date(2012, 1, 3)) == x
    assert resolve(m, "massive:ABC", date(2020, 1, 3)) is None  # still closed after run 3
    for result in results[1:]:
        assert report(result.ambiguous)[("massive", "ABC")]["reason"] == AMBIGUOUS_WINDOW_CLOSED
    # the dated composite label keeps its end
    now = latest(pa.concat_tables(tables), INSTRUMENT_IDENTIFIERS.natural_key)
    (label,) = rows_of(now, id_scheme="composite_figi", instrument_id=x)
    assert label["valid_to"] == date(2015, 6, 1)


FOREIGN = (("cik", "0000000999"), ("share_class_figi", "BBG001SYNS20"))


def foreign_labels(symbol: str = "ABC", *, composite: str | None = CY) -> list[dict]:
    """Undated labels of another company now trading under ``symbol``."""
    rows = [ob("massive", symbol, s, v) for s, v in FOREIGN]
    if composite is not None:
        rows.append(ob("massive", symbol, "composite_figi", composite))
    return rows


@pytest.mark.parametrize("case", ["openfigi_changed", "several", "no_composite", "no_span"])
def test_labels_of_an_answer_not_applied_never_land_on_the_kept_instrument(case):
    first = build(
        observations(
            ob("massive", "ABC", "composite_figi", CX, date(2010, 1, 4), date(2015, 6, 1)),
            ob("massive", "ABC", "cik", "0000000111", date(2010, 1, 4), date(2015, 6, 1)),
        ),
        spans=spans(("massive", "ABC", date(2010, 1, 4), date(2015, 5, 29))),
    )
    x = instrument_of(first.identifiers, CX)
    later = spans(("massive", "ABC", date(2010, 1, 4), date(2024, 5, 31)))
    obs = {
        # another composite, undated: the present-time answer names someone else
        "openfigi_changed": observations(*foreign_labels()),
        # the old (dated) composite and the new undated one: several candidates
        "several": observations(
            ob("massive", "ABC", "composite_figi", CX, None, date(2015, 6, 1)),
            *foreign_labels(),
        ),
        # no composite this run, only the new listing's labels
        "no_composite": observations(*foreign_labels(composite=None)),
        # no span this run, the observation names another composite
        "no_span": observations(*foreign_labels()),
    }[case]
    second = build(
        obs, spans=None if case == "no_span" else later,
        existing=first.identifiers, load_time=LATER,
    )  # fmt: skip
    labels = open_labels([first.identifiers, second.identifiers], x)
    assert not labels & set(FOREIGN)
    assert ("cik", "0000000111") in labels
    assert left_out(second)[("ABC", LABEL_ANSWER_NOT_APPLIED)] == obs.num_rows
    assert LABEL_ANSWER_NOT_APPLIED == "answer_not_applied"
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    assert resolve(m, "massive:ABC", date(2012, 1, 3)) == x  # the published window kept


def test_dated_observation_beats_a_stale_undated_one():
    # an old archived symbols fetch (active then, undated) next to a newer one (delisted)
    obs = observations(
        ob("massive", "ABC", "composite_figi", CX),
        ob("massive", "ABC", "composite_figi", CX, None, date(2024, 4, 16)),
    )
    result = build(
        obs, spans=spans(("massive", "ABC", date(2024, 1, 2), date(2024, 9, 13))),
        load_time=datetime(2024, 9, 16, tzinfo=UTC),
    )  # fmt: skip
    x = instrument_of(result.identifiers, CX)
    m = symbol_mappings(result.identifiers)
    assert resolve(m, "massive:ABC", date(2024, 3, 1)) == x
    assert resolve(m, "massive:ABC", date(2024, 9, 2)) is None  # never spliced past the end
    assert report(result.unresolved)[("massive", "ABC")]["reason"] == "uncovered_span"


def test_listed_symbols_never_priced_are_not_series():
    obs = observations(
        ob("massive", "AAA", "composite_figi", CX),
        ob("massive", "OLD1", "composite_figi", CY, None, date(2010, 1, 5)),
        ob("massive", "OLD2", "composite_figi", CV, date(2001, 1, 2), date(2010, 1, 5)),
        ob("massive", "NOFIGI", "ticker", "NOFIGI"),
        ob("private_history", "t_nospan", "composite_figi", C1, END),
    )
    result = build(obs, spans=spans(("massive", "AAA", date(2024, 1, 2), END)))
    assert mapping_rows(result, "massive:AAA")
    for sym in ("OLD1", "OLD2", "NOFIGI"):
        assert not mapping_rows(result, f"massive:{sym}")
    assert set(report(result.unresolved)) == {("private_history", "t_nospan")}  # export: still
    assert {k: r["reason"] for k, r in report(result.listed_not_priced).items()} == dict.fromkeys(
        [("massive", "OLD1"), ("massive", "OLD2"), ("massive", "NOFIGI")], LISTED_NOT_PRICED
    )
    assert not result.minted or len(result.minted) == 1  # only AAA's instrument
    # without any span table the observation windows still map (unchanged)
    assert mapping_rows(build(obs), "massive:OLD2")


def test_identical_rerun_emits_no_row():
    obs = observations(
        ob("private_history", "t_a", "composite_figi", CX, END),
        ob("private_history", "t_a", "export_member_id", "SYN UN Equity", END),
        ob("massive", "AAA", "composite_figi", CX),
        ob("massive", "AAA", "ticker", "AAA"),
        ob("massive", "AAA", "cik", "0000000111"),
    )
    sp = spans(
        ("private_history", "t_a", date(2000, 1, 3), date(2020, 3, 31)),
        ("massive", "AAA", date(2024, 1, 2), END),
    )
    results, tables = runs(*((obs, sp, LOAD + timedelta(days=d)) for d in range(3)))
    assert results[0].identifiers.num_rows > 0
    assert results[1].identifiers.num_rows == 0 and results[2].identifiers.num_rows == 0
    # a change is still written: the span grows, the massive window is extended
    longer = spans(
        ("private_history", "t_a", date(2000, 1, 3), date(2020, 3, 31)),
        ("massive", "AAA", date(2024, 1, 2), END + timedelta(days=3)),
    )
    grown = build(
        obs, spans=longer, existing=pa.concat_tables(tables), load_time=LOAD + timedelta(days=5)
    )
    assert [r["valid_to"] for r in mapping_rows(grown, "massive:AAA")] == [END + timedelta(days=4)]


# --- provenance: where a row goes, and the switch from the old rule (Spec A9) -------------------


def relabel(table: pa.Table, codes: dict, *, schemes=None, instruments=None) -> pa.Table:
    """``table`` with the rows of ``codes``' keys moved under their values: a store written by
    the old rule (OpenFIGI-derived labels and the cik link under the series' own source)."""
    rows = table.to_pylist()
    for r in rows:
        if r["source_code"] not in codes:
            continue
        if schemes is not None and r["id_scheme"] not in schemes:
            continue
        if instruments is not None and r["instrument_id"] not in instruments:
            continue
        r["source_code"] = codes[r["source_code"]]
    return pa.Table.from_pylist(rows, schema=table.schema)


def assert_one_instrument_per_label(table: pa.Table) -> None:
    """For every (scheme, value), at most one instrument holds an open row at any known_at."""
    for k in sorted(set(table["known_at"].to_pylist())):
        known = table.filter(pc.less_equal(table["known_at"], pa.scalar(k, table["known_at"].type)))
        holders: dict[tuple, set[str]] = {}
        for r in latest(known, INSTRUMENT_IDENTIFIERS.natural_key).to_pylist():
            if r["valid_to"] is None or r["valid_to"] > r["valid_date"]:
                holders.setdefault((r["id_scheme"], r["id_value"]), set()).add(r["instrument_id"])
        assert {key: ids for key, ids in holders.items() if len(ids) > 1} == {}, k


def test_export_dated_follows_origin_file():
    obs = observations(
        ob("zz_export", "t1", "composite_figi", CX, END),
        ob("massive", "ABC", "composite_figi", CY, END),
    )
    sp = spans(
        ("zz_export", "t1", date(2005, 1, 3), END), ("massive", "ABC", date(2005, 1, 3), END)
    )
    result = build(obs, spans=sp, sources={**SOURCES, "zz_export": file_source("zz_export")})
    # a file source's label is dated at its export: the span rule maps the whole span
    assert [r["valid_date"] for r in mapping_rows(result, "zz_export:t1")] == [date(2005, 1, 3)]
    # an adapter's dated observation maps from its own date only
    assert [r["valid_date"] for r in mapping_rows(result, "massive:ABC")] == [END]
    # whatever the code is called: without the file declaration, no span rule
    plain = build(obs, spans=sp, sources={**SOURCES, "zz_export": SourceInfo("zz_export", "x")})
    assert [r["valid_date"] for r in mapping_rows(plain, "zz_export:t1")] == [END]


def test_undeclared_code_in_sources_mapping_is_not_export_dated():
    obs = observations(ob("legacy", "t1", "composite_figi", CX, END))
    sp = spans(("legacy", "t1", date(2005, 1, 3), END))
    for sources in ({**SOURCES, "legacy": None}, SOURCES):  # None, or not in the mapping at all
        result = build(obs, spans=sp, sources=sources)
        assert [r["valid_date"] for r in mapping_rows(result, "legacy:t1")] == [END]
    # the same code declared a file source gets the span rule
    filed = build(obs, spans=sp, sources={**SOURCES, "legacy": file_source("legacy")})
    assert [r["valid_date"] for r in mapping_rows(filed, "legacy:t1")] == [date(2005, 1, 3)]


def switch_inputs():
    """A file series with an observed composite and ticker, a file series known only through
    OpenFIGI, an adapter series known only through OpenFIGI; and the SEC map of the three."""
    obs = observations(
        ob("my_export", "t1", "composite_figi", CX, END),
        ob("my_export", "t1", "ticker", "SYN", END),
    )
    figi = pa.concat_tables(
        [
            openfigi_one([("my_export", "t2")], composite=CY, ticker="TWO"),
            openfigi_one([("tiingo", "LIV")], composite=CA, ticker="LIV"),
        ]
    )
    sp = spans(
        ("my_export", "t1", date(2005, 1, 3), END),
        ("my_export", "t2", date(2015, 1, 2), END),
        ("tiingo", "LIV", date(2018, 1, 2), END),
    )
    sec = pa.table({"cik": [1, 2, 3], "ticker": ["SYN", "TWO", "LIV"]})
    return obs, figi, sp, sec


def test_switch_does_not_reemit_labels():
    obs, figi, sp, sec = switch_inputs()
    first = build(obs, figi, spans=sp)
    x, y, a = (instrument_of(first.identifiers, c) for c in (CX, CY, CA))
    linked = link_issuers(first.identifiers, sec, load_time=LOAD + timedelta(hours=1), as_of=END)
    # the store as the old rule wrote it: derived labels and the cik under the series' source
    old = relabel(linked, {OPENFIGI_SOURCE: "my_export", SEC_SOURCE: "my_export"},
                  instruments={x, y})  # fmt: skip
    old = relabel(old, {OPENFIGI_SOURCE: "tiingo", SEC_SOURCE: "tiingo"}, instruments={a})
    assert not {OPENFIGI_SOURCE, SEC_SOURCE} & set(old["source_code"].to_pylist())
    assert {r["instrument_id"] for r in rows_of(old, id_scheme="cik")} == {x, y, a}

    # the new rule at a later load: every label is already published, open, on its instrument
    again = build(obs, figi, spans=sp, existing=old, load_time=LATER)
    assert again.identifiers.num_rows == 0 and again.minted == ()
    store = pa.concat_tables([old, again.identifiers])
    relinked = link_issuers(store, sec, load_time=LATER + timedelta(hours=1), as_of=END)
    assert relinked.num_rows == store.num_rows  # the same CIK under my_export / tiingo: same
    assert_one_instrument_per_label(relinked)

    # a changed CIK closes the old-rule row and opens the new one under sec
    moved = link_issuers(
        relinked, pa.table({"cik": [9], "ticker": ["TWO"]}), load_time=LATER + timedelta(hours=2),
        as_of=END,
    )  # fmt: skip
    now = latest(moved, INSTRUMENT_IDENTIFIERS.natural_key)
    open_ciks = {
        (r["id_value"], r["source_code"])
        for r in rows_of(now, id_scheme="cik", instrument_id=y)
        if r["valid_to"] is None or r["valid_to"] > r["valid_date"]
    }
    assert open_ciks == {("0000000009", SEC_SOURCE)}
    assert_one_instrument_per_label(moved)


def test_derived_label_closed_elsewhere_this_run_is_still_emitted():
    # run 1: the export maps t1 to CX's instrument, with its composite label
    sp = spans(("my_export", "t1", date(2005, 1, 3), END), ("tiingo", "LIV", date(2018, 1, 2), END))
    first = build(observations(ob("my_export", "t1", "composite_figi", CX, END)), spans=sp)
    x = instrument_of(first.identifiers, CX)
    # run 2: a corrected export moves t1 to CY (its labels on x are closed) while OpenFIGI names
    # CX for a tiingo series: CX's label on x must stay open, now under openfigi
    second = build(
        observations(ob("my_export", "t1", "composite_figi", CY, END)),
        openfigi_one([("tiingo", "LIV")], composite=CX, ticker="LIV"),
        spans=sp, existing=first.identifiers, load_time=LATER,
    )  # fmt: skip
    tables = [first.identifiers, second.identifiers]
    assert ("composite_figi", CX) in open_labels(tables, x)
    assert {(r["source_code"], r["valid_to"]) for r in rows_of(
        second.identifiers, instrument_id=x, id_scheme="composite_figi"
    )} == {("my_export", END), (OPENFIGI_SOURCE, None)}  # fmt: skip
    assert_one_instrument_per_label(pa.concat_tables(tables))


def test_ended_label_never_holds_back_a_present_time_row():
    # run 1: a dead tiingo series observed CX and ticker LIV, both ended in 2010
    old = observations(
        ob("tiingo", "OLD", "composite_figi", CX, date(2005, 1, 3), date(2010, 1, 4)),
        ob("tiingo", "OLD", "ticker", "LIV", date(2005, 1, 3), date(2010, 1, 4)),
    )
    sp1 = spans(("tiingo", "OLD", date(2005, 1, 3), date(2010, 1, 3)))
    first = build(old, spans=sp1)
    x = instrument_of(first.identifiers, CX)
    # run 2: OpenFIGI maps a live massive series to the same instrument (CX, LIV)
    sp2 = combine_spans(sp1, spans(("massive", "LIV", date(2018, 1, 2), END)))
    second = build(
        None, openfigi_one([("massive", "LIV")], composite=CX, ticker="LIV"), spans=sp2,
        existing=first.identifiers, load_time=LATER,
    )  # fmt: skip
    assert [r["instrument_id"] for r in mapping_rows(second, "massive:LIV")] == [x]
    derived = {
        (r["id_scheme"], r["id_value"])
        for r in rows_of(second.identifiers, instrument_id=x, source_code=OPENFIGI_SOURCE)
    }
    assert {("ticker", "LIV"), ("composite_figi", CX)} <= derived  # the ended labels hold none
    both = pa.concat_tables([first.identifiers, second.identifiers])
    linked = link_issuers(
        both, pa.table({"cik": [5], "ticker": ["LIV"]}), load_time=LATER + timedelta(hours=1),
        as_of=END,
    )  # fmt: skip
    ciks = {(r["instrument_id"], r["id_value"], r["source_code"]) for r in rows_of(
        linked, id_scheme="cik"
    )}  # fmt: skip
    assert ciks == {(x, "0000000005", SEC_SOURCE)}
    assert_one_instrument_per_label(linked)


# --- chantier 4: a delisted instrument's export labels span its life ---------------------------


def _dead_inputs():
    obs = observations(
        ob("private_history", "t_dead", "composite_figi", CX, END),
        ob("private_history", "t_dead", "ticker", "DDD", END),
    )
    sp = spans(("private_history", "t_dead", date(2005, 1, 3), date(2015, 5, 29)))
    return obs, sp


def test_delisted_export_label_spans_the_instrument_life():
    obs, sp = _dead_inputs()
    result = build(obs, spans=sp)
    (ticker,) = rows_of(result.identifiers, id_scheme="ticker")
    assert (ticker["valid_date"], ticker["valid_to"]) == (date(2005, 1, 3), date(2015, 5, 30))
    (composite,) = rows_of(result.identifiers, id_scheme="composite_figi")
    assert (composite["valid_date"], composite["valid_to"]) == (date(2005, 1, 3), date(2015, 5, 30))


def test_live_export_label_unchanged():
    obs = observations(
        ob("private_history", "t_live", "composite_figi", CX, END),
        ob("private_history", "t_live", "ticker", "LLL", END),
    )
    sp = spans(("private_history", "t_live", date(2005, 1, 3), END))
    (ticker,) = rows_of(build(obs, spans=sp).identifiers, id_scheme="ticker")
    assert (ticker["valid_date"], ticker["valid_to"]) == (END, None)


def test_published_open_label_of_a_delisted_instrument_is_closed():
    obs, sp = _dead_inputs()
    first = build(obs, spans=sp).identifiers.to_pylist()
    # what a store mapped before the fix holds: the export label open-ended from the export date
    before = [
        {**r, "valid_date": END, "valid_to": None}
        if r["source_code"] == "private_history" and r["id_scheme"] != "source_symbol"
        else r
        for r in first
    ]
    existing = pa.Table.from_pylist(before, schema=build(obs, spans=sp).identifiers.schema)
    again = build(obs, spans=sp, existing=existing, load_time=LATER).identifiers
    tickers = sorted(rows_of(again, id_scheme="ticker"), key=lambda r: r["valid_date"])
    assert [(r["valid_date"], r["valid_to"]) for r in tickers] == [
        (date(2005, 1, 3), date(2015, 5, 30)),  # the dated label
        (END, END),  # the open one, closed (an empty window)
    ]


def test_recycled_export_ticker_dated_per_instrument():
    obs = observations(
        ob("private_history", "t_a", "composite_figi", CX, END),
        ob("private_history", "t_a", "ticker", "RRR", END),
        ob("private_history", "t_b", "composite_figi", CY, END),
        ob("private_history", "t_b", "ticker", "RRR", END),
    )
    sp = spans(
        ("private_history", "t_a", date(2005, 1, 3), date(2015, 5, 29)),
        ("private_history", "t_b", date(2016, 1, 4), END),
    )
    ids = build(obs, spans=sp).identifiers
    a, b = instrument_of(ids, CX), instrument_of(ids, CY)
    (ta,) = rows_of(ids, id_scheme="ticker", instrument_id=a)
    (tb,) = rows_of(ids, id_scheme="ticker", instrument_id=b)
    assert (ta["valid_date"], ta["valid_to"]) == (date(2005, 1, 3), date(2015, 5, 30))
    assert (tb["valid_date"], tb["valid_to"]) == (END, None)


def test_rerun_emits_nothing():
    obs, sp = _dead_inputs()
    first = build(obs, spans=sp)
    again = build(obs, spans=sp, existing=first.identifiers, load_time=LATER)
    assert again.identifiers.num_rows == 0


def test_live_export_listing_ending_just_before_the_export_stays_open():
    # review C1: the export's last kept session is a few days before its date (a holiday, a bar
    # closing after the export): the listing is live, its labels stay open from the export date
    obs = observations(
        ob("private_history", "t_eu", "composite_figi", CX, END),
        ob("private_history", "t_eu", "ticker", "EEE", END),
    )
    sp = spans(("private_history", "t_eu", date(2005, 1, 3), END - timedelta(days=4)))
    (ticker,) = rows_of(build(obs, spans=sp).identifiers, id_scheme="ticker")
    assert (ticker["valid_date"], ticker["valid_to"]) == (END, None)
    # the tolerance is a parameter: with none, the same listing counts as delisted
    (strict,) = rows_of(build(obs, spans=sp, delisted_after_days=0).identifiers, id_scheme="ticker")
    assert strict["valid_to"] == END - timedelta(days=3)


def test_life_counts_published_windows_of_series_outside_the_run():
    # review I1: an adapter keeps the instrument live; a later run over the export alone must not
    # re-date (nor close) the export's labels
    obs = observations(
        ob("private_history", "t_x", "composite_figi", CX, END),
        ob("private_history", "t_x", "ticker", "XXX", END),
        ob("massive", "XXX", "composite_figi", CX),
    )
    sp = spans(
        ("private_history", "t_x", date(2005, 1, 3), date(2024, 4, 19)),
        ("massive", "XXX", date(2022, 5, 2), END),
    )
    first = build(obs, spans=sp)
    (t1,) = rows_of(first.identifiers, id_scheme="ticker", source_code="private_history")
    assert (t1["valid_date"], t1["valid_to"]) == (END, None)
    only = observations(*[r for r in obs.to_pylist() if r["source_code"] == "private_history"])
    export_only = spans(("private_history", "t_x", date(2005, 1, 3), date(2024, 4, 19)))
    again = build(only, spans=export_only, existing=first.identifiers, load_time=LATER)
    assert not rows_of(again.identifiers, id_scheme="ticker")


def test_qualified_ticker_follows_its_instrument_into_death():
    # review I2: an openfigi qualified ticker published open is dated to the instrument's life too
    obs, sp = _dead_inputs()
    first = build(obs, spans=sp).identifiers.to_pylist()
    inst = next(r["instrument_id"] for r in first if r["id_scheme"] == "ticker")
    before = [
        {**r, "valid_date": END, "valid_to": None}
        if r["source_code"] == "private_history" and r["id_scheme"] != "source_symbol"
        else r
        for r in first
    ]
    qualified = {
        **before[0],
        "instrument_id": inst,
        "id_scheme": "ticker",
        "id_value": "DDD US",
        "source_code": "openfigi",
        "valid_date": END,
        "valid_to": None,
        "link_reason": None,
    }
    schema = build(obs, spans=sp).identifiers.schema
    existing = pa.Table.from_pylist([*before, qualified], schema=schema)
    again = build(obs, spans=sp, existing=existing, load_time=LATER).identifiers
    rows = sorted(rows_of(again, id_value="DDD US"), key=lambda r: r["valid_date"])
    assert [(r["valid_date"], r["valid_to"], r["source_code"]) for r in rows] == [
        (date(2005, 1, 3), date(2015, 5, 30), "openfigi"),
        (END, END, "openfigi"),
    ]


# --- rename predecessor: a closed, unpriced old ticker no longer claims the composite -----------
# Massive lists a renamed company's old ticker on the inactive list with the composite FIGI of
# the new one and a delisting date. Priced never, closed before the load: it is not a claimant,
# so the live ticker's present-time composite maps it. Anything less certain still claims.

OLD_END = date(2022, 6, 10)  # the old ticker's delisted_utc + 1 day (its window's end)


def renamed(*extra: dict, old_end=OLD_END) -> pa.Table:
    return observations(
        ob("massive", "NEW", "composite_figi", CY),
        ob("massive", "NEW", "ticker", "NEW"),
        ob("massive", "OLD", "composite_figi", CY, None, old_end),
        ob("massive", "OLD", "ticker", "OLD", None, old_end),
        *extra,
    )


LIVE = spans(("massive", "NEW", date(2022, 6, 10), END))


def test_closed_unpriced_predecessor_does_not_claim():
    got = build(renamed(), spans=LIVE)
    assert report(got.ambiguous) == {}
    y = instrument_of(got.identifiers, CY)
    assert [
        (r["instrument_id"], r["valid_date"], r["valid_to"])
        for r in mapping_rows(got, "massive:NEW")
    ] == [(y, date(2022, 6, 10), END + timedelta(days=1))]
    assert not mapping_rows(got, "massive:OLD")  # the old ticker is listed, never priced
    assert report(got.listed_not_priced)[("massive", "OLD")]["reason"] == "listed_not_priced"
    # its ticker label never lands on the instrument
    assert not rows_of(got.identifiers, id_scheme="ticker", id_value="OLD")
    m = symbol_mappings(got.identifiers)
    assert resolve(m, "massive:NEW", date(2024, 5, 31)) == y


def test_two_closed_predecessors_do_not_claim():
    older = ob("massive", "OLDER", "composite_figi", CY, date(2001, 1, 2), date(2015, 3, 2))
    got = build(renamed(older), spans=LIVE)
    assert report(got.ambiguous) == {}
    assert mapping_rows(got, "massive:NEW")


def test_closed_predecessor_leaves_two_live_claimants_shared():
    other = ob("massive", "NEW2", "composite_figi", CY)
    sp = spans(
        ("massive", "NEW", date(2022, 6, 10), END), ("massive", "NEW2", date(2023, 1, 3), END)
    )
    got = report(build(renamed(other), spans=sp).ambiguous)
    assert {k[1]: r["reason"] for k, r in got.items()} == {
        "NEW": "openfigi_shared",
        "NEW2": "openfigi_shared",
    }


@pytest.mark.parametrize(
    "case",
    ["priced", "delisting_ahead", "delisted_at_load", "open_window", "no_spans", "manual"],
)
def test_predecessor_still_claims_when_not_certainly_dead(case):
    kw: dict = {"spans": LIVE}
    obs = renamed()
    if case == "priced":  # the old ticker has a span: a series, not a listing
        kw["spans"] = spans(
            ("massive", "NEW", date(2022, 6, 10), END),
            ("massive", "OLD", date(2001, 1, 2), date(2022, 6, 9)),
        )
    elif case == "delisting_ahead":  # a delisting announced for after the load
        obs = renamed(old_end=LOAD.date() + timedelta(days=30))
    elif case == "delisted_at_load":  # the window ends the day after the load date: open at it
        obs = renamed(old_end=LOAD.date() + timedelta(days=1))
    elif case == "open_window":  # on the list without a delisting (a when-issued line)
        obs = renamed(old_end=None)
    elif case == "no_spans":  # whether the old ticker is priced cannot be known
        kw.pop("spans")
    elif case == "manual":  # a reviewed row names the old ticker
        kw["manual"] = pa.Table.from_pylist(
            [
                {
                    "source_code": "massive",
                    "source_symbol": "OLD",
                    "instrument_id": None,
                    "composite_figi": CX,
                    "valid_date": date(2001, 1, 2),
                    "valid_to": OLD_END,
                    "link_reason": None,
                }
            ],
            schema=MANUAL_SCHEMA,
        )
    got = report(build(obs, **kw).ambiguous)
    assert got[("massive", "NEW")]["reason"] == "openfigi_shared"


def test_predecessor_window_ending_on_the_load_date_is_closed():
    got = build(renamed(old_end=LOAD.date()), spans=LIVE)
    assert report(got.ambiguous) == {}


def test_predecessor_priced_in_an_earlier_run_still_claims():
    first = build(renamed(), spans=spans(("massive", "OLD", date(2001, 1, 2), date(2022, 6, 9))))
    assert mapping_rows(first, "massive:OLD")  # priced then: mapped over its own window
    # its published window is a claim across runs, whatever this run's spans say
    second = build(renamed(), spans=LIVE, existing=first.identifiers, load_time=LATER)
    assert report(second.ambiguous)[("massive", "NEW")]["reason"] == "openfigi_shared"


def test_predecessor_with_one_open_window_of_the_composite_still_claims():
    back = ob("massive", "OLD", "composite_figi", CY, date(2023, 1, 3))  # the old ticker came back
    got = report(build(renamed(back), spans=LIVE).ambiguous)
    assert got[("massive", "NEW")]["reason"] == "openfigi_shared"


def test_predecessor_rule_is_stable_across_runs():
    first = build(renamed(), spans=LIVE)
    later = spans(("massive", "NEW", date(2022, 6, 10), END + timedelta(days=3)))
    second = build(renamed(), spans=later, existing=first.identifiers, load_time=LATER)
    assert report(second.ambiguous) == {} and second.minted == ()
    rows = mapping_rows(second, "massive:NEW")
    assert [(r["valid_date"], r["valid_to"]) for r in rows] == [
        (date(2022, 6, 10), END + timedelta(days=4))  # only the end grows
    ]


def test_export_dated_predecessor_still_claims():
    # a history file's labels are dated at its export: a closed one is no proof of a rename
    figi = figi_results(
        [("private_history", "NEW")], [{"data": [{"figi": CY, "compositeFIGI": CY}]}]
    )
    obs = observations(ob("private_history", "OLD", "composite_figi", CY, None, OLD_END))
    sp = spans(("private_history", "NEW", date(2022, 6, 10), END))
    got = report(build(obs, figi, spans=sp).ambiguous)
    assert got[("private_history", "NEW")]["reason"] == "openfigi_shared"


def test_predecessor_priced_under_another_composite_still_claims():
    # published on another instrument: once priced, never a mere listing, whatever it names now
    once = observations(ob("massive", "OLD", "composite_figi", CX, date(2001, 1, 2), OLD_END))
    first = build(once, spans=spans(("massive", "OLD", date(2001, 1, 2), date(2022, 6, 9))))
    assert mapping_rows(first, "massive:OLD")
    second = build(renamed(), spans=LIVE, existing=first.identifiers, load_time=LATER)
    assert report(second.ambiguous)[("massive", "NEW")]["reason"] == "openfigi_shared"


# --- rename predecessor, review: what still blocks, and the migration off the manual rows -------


def test_predecessor_on_both_lists_still_claims():
    # closed on the inactive list, undated on the active one: a live listing states the composite
    live = ob("massive", "OLD", "composite_figi", CY)
    got = report(build(renamed(live), spans=LIVE).ambiguous)
    assert got[("massive", "NEW")]["reason"] == "openfigi_shared"


def test_backfill_of_the_old_ticker_blocks_the_live_one_again():
    # known limit: once the archive holds the old ticker's sessions it is priced, so it claims
    first = build(renamed(), spans=LIVE)
    assert mapping_rows(first, "massive:NEW")
    deeper = spans(
        ("massive", "NEW", date(2022, 6, 10), END + timedelta(days=3)),
        ("massive", "OLD", date(2001, 1, 2), date(2022, 6, 9)),
    )
    second = build(renamed(), spans=deeper, existing=first.identifiers, load_time=LATER)
    assert report(second.ambiguous)[("massive", "NEW")]["reason"] == "openfigi_shared"
    assert not mapping_rows(second, "massive:NEW")  # the live window stops growing
    assert report(second.unresolved)[("massive", "NEW")]["reason"] == "uncovered_span"
    m = symbol_mappings(pa.concat_tables([first.identifiers, second.identifiers]))
    y = instrument_of(first.identifiers, CY)
    assert resolve(m, "massive:NEW", END) == y  # kept as published, never withdrawn


def test_live_ticker_known_through_openfigi_only():
    figi = figi_results([("massive", "NEW")], [{"data": [{"figi": CY, "compositeFIGI": CY}]}])
    obs = observations(ob("massive", "OLD", "composite_figi", CY, None, OLD_END))
    got = build(obs, figi, spans=LIVE)
    assert report(got.ambiguous) == {}
    assert mapping_rows(got, "massive:NEW")


def test_load_date_is_the_utc_date():
    # 00:30 in Paris on June 3 is June 2 in UTC: a window ending June 3 is open at the load
    paris = datetime(2024, 6, 3, 0, 30, tzinfo=timezone(timedelta(hours=2)))
    got = build(renamed(old_end=date(2024, 6, 3)), spans=LIVE, load_time=paris)
    assert report(got.ambiguous)[("massive", "NEW")]["reason"] == "openfigi_shared"
    assert (
        report(build(renamed(old_end=date(2024, 6, 2)), spans=LIVE, load_time=paris).ambiguous)
        == {}
    )


def history_seed():
    """The live company's instrument, published from a history file (as on the NAS)."""
    obs = observations(ob("private_history", "t_y", "composite_figi", CY, None, END))
    return build(obs, spans=spans(("private_history", "t_y", date(2010, 1, 4), END)))


def manual_new(instrument_id: str, start: date) -> pa.Table:
    row = {
        "source_code": "massive",
        "source_symbol": "NEW",
        "instrument_id": instrument_id,
        "composite_figi": None,
        "valid_date": start,
        "valid_to": None,
        "link_reason": None,
    }
    return pa.Table.from_pylist([row], schema=MANUAL_SCHEMA)


def test_removing_the_manual_row_maps_the_live_ticker_on_the_same_instrument():
    # before the rule: the live ticker is shared, a reviewed manual row maps it
    seed = history_seed()
    y = instrument_of(seed.identifiers, CY)
    first = build(
        renamed(),
        spans=LIVE,
        existing=seed.identifiers,
        load_time=LATER,
        manual=manual_new(y, date(2022, 6, 10)),
    )
    assert [r["source_code"] for r in mapping_rows(first, "massive:NEW")] == ["manual"]
    both = pa.concat_tables([seed.identifiers, first.identifiers])
    # the row removed from the file (an empty table: the file is the whole truth)
    later = LATER + timedelta(days=1)
    second = build(
        renamed(),
        spans=LIVE,
        existing=both,
        load_time=later,
        manual=manual_new(y, date(2022, 6, 10)).slice(0, 0),
    )
    assert second.minted == () and report(second.ambiguous) == {}
    rows = mapping_rows(second, "massive:NEW")
    assert {(r["source_code"], r["valid_date"], r["valid_to"]) for r in rows} == {
        ("manual", date(2022, 6, 10), date(2022, 6, 10)),  # closed: an empty window
        ("massive", date(2022, 6, 10), END + timedelta(days=1)),
    }
    m = symbol_mappings(pa.concat_tables([both, second.identifiers]))
    assert resolve(m, "massive:NEW", END) == y


def test_removing_the_manual_row_while_the_old_ticker_is_priced_leaves_a_gap():
    # why the migration is a dry run first: a priced old ticker still claims
    seed = history_seed()
    y = instrument_of(seed.identifiers, CY)
    priced = spans(
        ("massive", "NEW", date(2022, 6, 10), END),
        ("massive", "OLD", date(2001, 1, 2), date(2022, 6, 9)),
    )
    first = build(
        renamed(),
        spans=priced,
        existing=seed.identifiers,
        load_time=LATER,
        manual=manual_new(y, date(2022, 6, 10)),
    )
    both = pa.concat_tables([seed.identifiers, first.identifiers])
    later = LATER + timedelta(days=1)
    empty = manual_new(y, date(2022, 6, 10)).slice(0, 0)
    second = build(renamed(), spans=priced, existing=both, load_time=later, manual=empty)
    assert report(second.ambiguous)[("massive", "NEW")]["reason"] == "openfigi_shared"
    m = symbol_mappings(pa.concat_tables([both, second.identifiers]))
    assert resolve(m, "massive:NEW", END) is None
