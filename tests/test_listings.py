"""Exchange-qualified tickers from OpenFIGI (chantier 4, spec design 3). Synthetic values only."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pyarrow as pa
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS

from market_data.resolve import listings

LOAD = datetime(2026, 12, 1, 8, tzinfo=UTC)
FA, FB, FC = "BBG000TESTA1", "BBG000TESTB2", "BBG000TESTC3"


def ident(inst, scheme, value, source="private_history", start=date(2026, 11, 30), end=None):
    return {
        "instrument_id": inst, "id_scheme": scheme, "id_value": value, "valid_to": end,
        "link_reason": None, "known_at_basis": "load_time", "valid_date": start,
        "known_at": LOAD, "known_at_kind": "collected", "source_code": source,
        "source_doc_id": None,
    }  # fmt: skip


def table(*rows) -> pa.Table:
    return pa.Table.from_pylist(list(rows), schema=INSTRUMENT_IDENTIFIERS.schema)


def answer(ticker, exch, figi):
    return {"data": [{"ticker": ticker, "exchCode": exch, "compositeFIGI": figi}]}


def test_one_job_per_instrument_without_a_qualified_ticker():
    ids = table(
        ident("mof:a", "composite_figi", FA), ident("mof:a", "ticker", "AAA"),
        ident("mof:b", "composite_figi", FB), ident("mof:b", "ticker", "BBB"),
        ident("mof:b", "ticker", "BBB XX", source="openfigi"),
    )  # fmt: skip
    assert listings.composite_jobs(ids) == [("mof:a", FA)]
    assert listings.composite_job(FA) == {"idType": "ID_BB_GLOBAL", "idValue": FA}


def test_qualified_row_takes_the_plain_ticker_dates():
    life = (date(2005, 1, 3), date(2015, 5, 30))
    ids = table(
        ident("mof:a", "composite_figi", FA, *(("private_history",) + life)),
        ident("mof:a", "ticker", "DDD", "private_history", *life),
    )
    result = listings.qualified_tickers([("mof:a", FA)], [answer("DDD", "xx", FA)], ids,
                                        load_time=LOAD)  # fmt: skip
    (row,) = result.rows.to_pylist()
    assert (row["id_scheme"], row["id_value"], row["source_code"]) == (
        "ticker",
        "DDD XX",
        "openfigi",
    )
    assert (row["valid_date"], row["valid_to"]) == life
    assert (result.mismatched, result.unanswered) == (0, 0)


def test_without_a_plain_ticker_the_row_starts_at_the_load_date():
    ids = table(ident("mof:c", "composite_figi", FC))
    result = listings.qualified_tickers([("mof:c", FC)], [answer("CCC", "YY", FC)], ids,
                                        load_time=LOAD)  # fmt: skip
    (row,) = result.rows.to_pylist()
    assert (row["id_value"], row["valid_date"], row["valid_to"]) == ("CCC YY", LOAD.date(), None)


def test_answer_ticker_differs_is_reported_not_applied():
    ids = table(ident("mof:a", "composite_figi", FA), ident("mof:a", "ticker", "AAA"))
    result = listings.qualified_tickers([("mof:a", FA)], [answer("ZZZ", "XX", FA)], ids,
                                        load_time=LOAD)  # fmt: skip
    assert result.rows.num_rows == 0 and result.mismatched == 1


def test_warning_answer_counts_unanswered():
    ids = table(ident("mof:a", "composite_figi", FA))
    result = listings.qualified_tickers([("mof:a", FA)], [{"warning": "No identifier found."}], ids,
                                        load_time=LOAD)  # fmt: skip
    assert result.rows.num_rows == 0 and result.unanswered == 1


def test_closed_composite_and_empty_windows_are_skipped():
    ids = table(
        ident("mof:a", "composite_figi", FA, start=date(2020, 1, 1), end=date(2020, 1, 1)),
        ident("mof:b", "composite_figi", FB, start=date(2005, 1, 3), end=date(2015, 5, 30)),
    )
    # an empty (closed) window names nothing; a dated composite of a dead listing still does
    assert listings.composite_jobs(ids) == [("mof:b", FB)]


def test_qualified_row_starts_with_the_oldest_row_of_its_plain_ticker():
    # review M1: an adapter's ticker since 2005 and the export's from its date: the qualified row
    # covers the whole span the plain ticker is known
    ids = table(
        ident("mof:a", "composite_figi", FA),
        ident("mof:a", "ticker", "XXX", source="massive", start=date(2005, 1, 3)),
        ident("mof:a", "ticker", "XXX"),
    )
    result = listings.qualified_tickers([("mof:a", FA)], [answer("XXX", "US", FA)], ids,
                                        load_time=LOAD)  # fmt: skip
    (row,) = result.rows.to_pylist()
    assert (row["valid_date"], row["valid_to"]) == (date(2005, 1, 3), None)
