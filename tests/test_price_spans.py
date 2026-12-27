"""``api.price_spans``: which sources of a store hold prices of an instrument, and from when."""

import pytest
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS, PRICES
from open_data_store.reader import Store
from test_api import AS_OF, CLOSES, I1, I2, SESS, _config, _ident, _land, _price

from market_data import api

DAYS = SESS["session_date"].to_pylist()


def _spans(tmp_path, prices, ids, inputs, **kw):
    cfg = _config(tmp_path)
    _land(cfg, [(PRICES, prices), (INSTRUMENT_IDENTIFIERS, ids)])
    with Store.open(cfg) as s:
        table = api.price_spans(inputs, store=s, **kw)
    assert table.schema.equals(api.PRICE_SPANS_SCHEMA)
    return [tuple(r.values()) for r in table.to_pylist()]


TWO = [
    _ident(I1, "source_symbol", "tiingo:AAA", "tiingo"),
    _ident(I1, "source_symbol", "my_broker:tok", "my_broker"),
    _ident(I1, "ticker", "AAA", "openfigi"),
]


def test_one_row_per_input_and_source(tmp_path):
    prices = [_price("AAA", d, 1.0) for d in DAYS[2:]]
    prices += [_price("tok", d, 1.0, "my_broker") for d in DAYS[:3]]
    got = _spans(tmp_path, prices, TWO, ["AAA", "NOPE", I1], as_of=AS_OF)
    mine = [("my_broker", DAYS[0], DAYS[2]), ("tiingo", DAYS[2], DAYS[-1])]
    assert got == [(label, I1, *row) for label in ("AAA", I1) for row in mine]


def test_only_prices_known_at_as_of(tmp_path):
    prices = [_price("AAA", d, 1.0) for d in DAYS]
    got = _spans(tmp_path, prices, TWO, ["AAA"], as_of=CLOSES[DAYS[1]])
    assert got == [("AAA", I1, "tiingo", DAYS[0], DAYS[1])]
    with pytest.raises(ValueError):
        api.price_spans(["AAA"], store=object(), as_of=AS_OF.replace(tzinfo=None))


def test_a_reused_symbol_counts_only_while_it_names_the_instrument(tmp_path):
    ids = [
        _ident(I2, "source_symbol", "tiingo:AAA", "tiingo", valid_to=DAYS[2]),
        _ident(I1, "source_symbol", "tiingo:AAA", "tiingo", valid=DAYS[2]),
        _ident(I1, "ticker", "AAA", "openfigi", valid=DAYS[2]),
    ]
    prices = [_price("AAA", d, 1.0) for d in DAYS]
    got = _spans(tmp_path, prices, ids, ["AAA"], as_of=AS_OF)
    assert got == [("AAA", I1, "tiingo", DAYS[2], DAYS[-1])]


def test_two_series_of_one_source_that_disagree_give_no_dates(tmp_path):
    ids = [
        *TWO,
        _ident(I1, "source_symbol", "tiingo:AAZ", "tiingo"),
        _ident(I2, "source_symbol", "tiingo:BBB", "tiingo"),
        _ident(I2, "ticker", "BBB", "openfigi"),
    ]
    prices = [_price("AAA", DAYS[0], 1.0), _price("AAZ", DAYS[0], 9.0), _price("BBB", DAYS[0], 5.0)]
    got = _spans(tmp_path, prices, ids, ["AAA", "BBB"], as_of=AS_OF)
    assert got == [("AAA", I1, "tiingo", None, None), ("BBB", I2, "tiingo", DAYS[0], DAYS[0])]


def test_an_ambiguous_input_has_no_row_and_fails_nothing(tmp_path):
    ids = [
        *TWO,
        _ident(I1, "ticker", "DUP", "openfigi"),
        _ident(I2, "ticker", "DUP", "openfigi"),
    ]
    got = _spans(tmp_path, [_price("AAA", DAYS[0], 1.0)], ids, ["DUP", "AAA"], as_of=AS_OF)
    assert got == [("AAA", I1, "tiingo", DAYS[0], DAYS[0])]


def test_mapped_without_a_price_and_empty_store(tmp_path):
    assert _spans(tmp_path, [_price("AAZ", DAYS[0], 1.0)], TWO, ["AAA"], as_of=AS_OF) == []
    with Store.open(_config(tmp_path / "empty")) as s:
        assert api.price_spans(["AAA"], store=s).num_rows == 0
