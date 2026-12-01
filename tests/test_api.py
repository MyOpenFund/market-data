import dataclasses
import json
from datetime import UTC, date, datetime

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pytest
from open_data_store.config import StoreConfig
from open_data_store.contracts.standard.market import (
    CORPORATE_ACTIONS,
    INSTRUMENT_IDENTIFIERS,
    MARKET_CONTRACTS,
    PRICES,
)
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.market.asof import sessions
from open_data_store.market.returns import resolve_actions, resolve_prices, total_return
from open_data_store.publisher import approve_contract, publish_pending
from open_data_store.reader import Store
from open_data_store.sources import SourceInfo, discover_sources, sources_table
from open_data_store.writer.batch import write_batch

from market_data import api
from market_data.adapters._quota import STATE_DIR_ENV
from market_data.adapters.base import ADAPTER_ENV
from market_data.adapters.tiingo import TiingoAdapter
from market_data.api import (
    LIVE_PREFIX,
    AmbiguousSourceError,
    MissingKeyError,
    UnknownInstrumentError,
    UnknownSourceError,
)
from market_data.archive import MemoryArchive

KEY = "synthetic-tiingo-key-0000"
NOW = datetime(2025, 6, 10, 12, 0, tzinfo=UTC)
START, END = date(2025, 6, 2), date(2025, 6, 6)
SESS = sessions("XNYS", START, END)
CLOSES = dict(zip(SESS["session_date"].to_pylist(), SESS["close_utc"].to_pylist(), strict=True))
I1 = "mof:" + "1" * 32
I2 = "mof:" + "2" * 32


def bar(day: str, close: float, *, div: float = 0.0, split: float = 1.0) -> dict:
    return {
        "date": f"{day}T00:00:00.000Z",
        "open": close,
        "high": close + 1,
        "low": close - 1,
        "close": close,
        "volume": 1000,
        "adjClose": close,
        "divCash": div,
        "splitFactor": split,
    }


PAYLOADS = {
    "AAA": [
        bar("2025-06-02", 100.0),
        bar("2025-06-03", 101.0),
        bar("2025-06-04", 100.0, div=0.5),
        bar("2025-06-05", 51.0, split=2.0),
        bar("2025-06-06", 52.0),
    ],
    "BBB": [bar("2025-06-02", 20.0), bar("2025-06-03", 21.0)],
}


def transport(requests: list | None = None) -> httpx.MockTransport:
    def answer(request: httpx.Request) -> httpx.Response:
        if requests is not None:
            requests.append(request)
        ticker = request.url.path.split("/")[3]
        if ticker not in PAYLOADS:
            return httpx.Response(404, json={"detail": "Error: Ticker 'X' not found"})
        return httpx.Response(200, content=json.dumps(PAYLOADS[ticker]).encode())

    return httpx.MockTransport(answer)


def fake_tiingo(requests: list | None = None) -> TiingoAdapter:
    return TiingoAdapter(
        KEY,
        transport=transport(requests),
        state_dir=None,
        min_spacing_s=0,
        sleep=lambda s: None,
        now=lambda: NOW,
    )


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.setenv(STATE_DIR_ENV, str(tmp_path / "quota-state"))
    for var in ("TIINGO_API_KEY", "MASSIVE_API_KEY", ADAPTER_ENV):
        monkeypatch.delenv(var, raising=False)


# --- none profile ----------------------------------------------------------------------------


def test_none_profile_needs_key():
    with pytest.raises(MissingKeyError, match="TIINGO_API_KEY") as info:
        api.prices(["AAA"], START, END)
    assert "free account at https://www.tiingo.com" in str(info.value)
    with pytest.raises(MissingKeyError, match="MASSIVE_API_KEY") as info:
        api.prices(["AAA"], START, END, source="massive")
    assert "free account at https://massive.com" in str(info.value)


def test_none_profile_key_never_in_errors(monkeypatch):
    monkeypatch.setenv("TIINGO_API_KEY", "bad key with spaces")
    with pytest.raises(Exception) as info:
        api.prices(["AAA"], START, END)
    assert "bad key" not in str(info.value)


def test_none_profile_raw_prices_keyed_by_live_id_and_input():
    requests: list = []
    out = api.prices(["AAA", "BBB"], START, END, adapter=fake_tiingo(requests), as_of=NOW)
    assert len(requests) == 2
    assert out.column_names == list(api.RAW_LIVE_SCHEMA.names)
    rows = out.to_pylist()
    assert {r["instrument_id"] for r in rows} == {"live:tiingo:AAA", "live:tiingo:BBB"}
    assert all(r["instrument_id"] == f"{LIVE_PREFIX}tiingo:{r['input']}" for r in rows)
    aaa = [r for r in rows if r["input"] == "AAA"]
    assert [r["close"] for r in aaa] == [100.0, 101.0, 100.0, 51.0, 52.0]
    assert all(r["source_code"] == "tiingo" for r in rows)


def _expected_total_return(symbols: list[str]) -> pa.Table:
    """The recipe on the same rows, built by hand: raw closes, divCash, splitFactor."""
    prices, actions, ids = [], [], []
    for s in symbols:
        ids.append(
            dict(
                instrument_id=f"live:tiingo:{s}",
                id_scheme="source_symbol",
                id_value=f"tiingo:{s}",
                valid_to=None,
                link_reason=None,
                known_at_basis="load_time",
                valid_date=date(1900, 1, 1),
                known_at=NOW,
                known_at_kind="collected",
                source_code="tiingo",
                source_doc_id=None,
            )
        )
        for b in PAYLOADS[s]:
            day = date.fromisoformat(b["date"][:10])
            prices.append(
                dict(
                    source_symbol=s,
                    open=b["open"],
                    high=b["high"],
                    low=b["low"],
                    close=b["close"],
                    volume=b["volume"],
                    currency="USD",
                    price_basis="raw",
                    known_at_basis="session_close",
                    valid_date=day,
                    known_at=CLOSES[day],
                    known_at_kind="published",
                    source_code="tiingo",
                    source_doc_id=None,
                )
            )
            base = dict(
                source_symbol=s,
                action_seq=0,
                announce_date=None,
                record_date=None,
                pay_date=None,
                amount=None,
                currency=None,
                amount_basis=None,
                per_share_basis=None,
                ratio_old=None,
                ratio_new=None,
                spinoff_symbol=None,
                known_at_basis="ex_date_assumed",
                valid_date=day,
                known_at=NOW,
                known_at_kind="published",
                source_code="tiingo",
                source_doc_id=None,
            )
            if b["divCash"]:
                actions.append(
                    {
                        **base,
                        "action_type": "cash_dividend_regular",
                        "source_action_type": "divCash",
                        "amount": b["divCash"],
                        "currency": "USD",
                    }
                )
            if b["splitFactor"] != 1:
                actions.append(
                    {
                        **base,
                        "action_type": "split",
                        "source_action_type": "splitFactor",
                        "ratio_old": 1.0,
                        "ratio_new": b["splitFactor"],
                    }
                )
    p = pa.Table.from_pylist(prices, schema=PRICES.schema)
    a = pa.Table.from_pylist(actions, schema=CORPORATE_ACTIONS.schema)
    i = pa.Table.from_pylist(ids, schema=INSTRUMENT_IDENTIFIERS.schema)
    rp = resolve_prices(p, i, as_of=NOW, precedence=())
    ra = resolve_actions(a, i, as_of=NOW, precedence=())
    return total_return(rp, ra, SESS)


def test_none_profile_total_return_matches_recipe():
    out = api.prices(
        ["AAA", "BBB"], START, END, adjust="total_return", adapter=fake_tiingo(), as_of=NOW
    )
    expected = _expected_total_return(["AAA", "BBB"])
    assert out.column_names == list(api.TOTAL_RETURN_LIVE_SCHEMA.names)
    got = out.drop_columns(["input"])
    assert got.to_pylist() == expected.to_pylist()
    aaa = {r["session_date"]: r["tr_index"] for r in out.to_pylist() if r["input"] == "AAA"}
    # the 0.5 dividend and the 2:1 split are both applied
    assert aaa[date(2025, 6, 4)] / aaa[date(2025, 6, 3)] == pytest.approx(100.5 / 101.0)
    assert aaa[date(2025, 6, 5)] / aaa[date(2025, 6, 4)] == pytest.approx(102.0 / 100.0)


def test_none_profile_unknown_instrument_lists_inputs():
    with pytest.raises(UnknownInstrumentError, match="ZZZ") as info:
        api.prices(["AAA", "ZZZ"], START, END, adapter=fake_tiingo(), as_of=NOW)
    assert info.value.inputs == ("ZZZ",)


def test_none_profile_persists_nothing(tmp_path):
    before = sorted(p for p in tmp_path.rglob("*"))
    api.prices(["AAA"], START, END, adapter=fake_tiingo(), as_of=NOW)
    assert sorted(p for p in tmp_path.rglob("*")) == before


def test_arguments_checked():
    with pytest.raises(ValueError, match="adjust"):
        api.prices(["AAA"], START, END, adjust="adjusted", adapter=fake_tiingo())
    with pytest.raises(ValueError, match="profile"):
        api.prices(["AAA"], START, END, profile="local", adapter=fake_tiingo())
    with pytest.raises(ValueError, match="start"):
        api.prices(["AAA"], END, START, adapter=fake_tiingo())
    with pytest.raises(ValueError, match="instrument"):
        api.prices([], START, END, adapter=fake_tiingo())
    with pytest.raises(ValueError, match="instrument"):
        api.prices("AAA", START, END, adapter=fake_tiingo())
    with pytest.raises(ValueError, match="source"):
        api.prices(["AAA"], START, END, source="yahoo")


def test_memory_archive_reads_like_the_raw_archive():
    from market_data.adapters.base import FetchResult

    mem = MemoryArchive()
    r = FetchResult("tiingo", "AAA", "prices", START, END, NOW, "ok", b"[]", "application/json")
    ref = mem.put(r)
    assert ref.startswith("memory:")
    assert mem.symbols("tiingo", "prices") == ["AAA"]
    assert list(mem.history("tiingo", "AAA", "prices")) == [r]
    assert list(mem.history("tiingo", "AAA", "actions")) == []


# --- server profile --------------------------------------------------------------------------

AS_OF = datetime(2025, 6, 9, 0, 0, tzinfo=UTC)
LOADED = datetime(2025, 6, 8, 0, 0, tzinfo=UTC)


def _price(symbol, day, close, source="tiingo"):
    return dict(
        source_symbol=symbol,
        open=None,
        high=None,
        low=None,
        close=close,
        volume=10,
        currency="USD",
        price_basis="raw",
        known_at_basis="session_close",
        valid_date=day,
        known_at=CLOSES[day],
        known_at_kind="published",
        source_code=source,
        source_doc_id=None,
    )


def _ident(instrument, scheme, value, source, valid=date(2000, 1, 1), valid_to=None):
    return dict(
        instrument_id=instrument,
        id_scheme=scheme,
        id_value=value,
        valid_to=valid_to,
        link_reason=None,
        known_at_basis="load_time",
        valid_date=valid,
        known_at=LOADED,
        known_at_kind="collected",
        source_code=source,
        source_doc_id=None,
    )


# synthetic user sources (history files): declared with origin "file"
FILE_SOURCES = {
    c: SourceInfo(code=c, licence="synthetic test licence", origin="file")
    for c in ("my_broker", "other_broker")
}


def _config(tmp_path) -> StoreConfig:
    cfg = StoreConfig(data_root=tmp_path / "store", catalog=str(tmp_path / "meta.ducklake"))
    for c in (*MARKET_CONTRACTS, SOURCES):
        approve_contract(cfg, c, "test")
    return cfg


def _land(cfg: StoreConfig, batches, *, undeclared=()) -> None:
    """Publish ``batches`` ((contract, rows) pairs) after one ``sources`` batch declaring every
    code they carry (installed or ``FILE_SOURCES``) except ``undeclared``: rows landed before
    declarations existed, published with the check switched off."""
    declared = {**discover_sources(), **FILE_SOURCES}
    codes = {r["source_code"] for _, rows in batches for r in rows} - set(undeclared)
    infos = sources_table([declared[c] for c in sorted(codes)], known_at=LOADED)
    for contract, table in [(SOURCES, infos)] + [
        (c, pa.Table.from_pylist(rows, schema=c.schema)) for c, rows in batches if rows
    ]:
        write_batch(contract, table, landing_root=cfg.landing, run_id="t", producer="test")
    kw = {}
    if undeclared:
        kw["contracts"] = {
            (c.name, c.major): dataclasses.replace(c, requires_declared_source=False)
            for c in MARKET_CONTRACTS
        }
        kw["contracts"][(SOURCES.name, SOURCES.major)] = SOURCES
    assert publish_pending(cfg, **kw).exit_code == 0


@pytest.fixture
def store(tmp_path):
    cfg = _config(tmp_path)
    days = SESS["session_date"].to_pylist()
    prices = [_price("AAA", d, 100.0 + i) for i, d in enumerate(days)]
    prices += [_price("BBB", d, 20.0 + i) for i, d in enumerate(days)]
    dividend = dict(
        source_symbol="AAA",
        action_type="cash_dividend_regular",
        action_seq=0,
        source_action_type="divCash",
        announce_date=None,
        record_date=None,
        pay_date=None,
        amount=1.0,
        currency="USD",
        amount_basis=None,
        per_share_basis=None,
        ratio_old=None,
        ratio_new=None,
        spinoff_symbol=None,
        known_at_basis="ex_date_assumed",
        valid_date=days[2],
        known_at=CLOSES[days[1]],
        known_at_kind="published",
        source_code="tiingo",
        source_doc_id=None,
    )
    ids = [
        _ident(I1, "source_symbol", "tiingo:AAA", "tiingo"),
        _ident(I2, "source_symbol", "tiingo:BBB", "tiingo"),
        _ident(I1, "ticker", "AAA", "openfigi"),
        _ident(I1, "composite_figi", "BBG000FAKC01", "openfigi"),
        _ident(I2, "cik", "0000000042", "sec"),
        _ident(I2, "ticker", "PRIV", "my_broker"),
    ]
    _land(cfg, [(PRICES, prices), (CORPORATE_ACTIONS, [dividend]), (INSTRUMENT_IDENTIFIERS, ids)])
    with Store.open(cfg) as s:
        yield s


def test_server_profile_reads_store(store):
    kw = dict(profile="server", store=store, as_of=AS_OF)
    out = api.prices(["AAA", "42", "BBG000FAKC01"], START, END, **kw)
    assert out.column_names == list(api.RAW_SERVER_SCHEMA.names)
    assert "input" not in out.column_names
    assert set(out["instrument_id"].to_pylist()) == {I1, I2}
    aaa = out.filter(pc.equal(out["instrument_id"], I1))
    assert aaa["close"].to_pylist() == [100.0, 101.0, 102.0, 103.0, 104.0]

    tr = api.prices([I1], START, END, adjust="total_return", **kw)
    assert tr.column_names == list(api.TOTAL_RETURN_SERVER_SCHEMA.names)
    level = {r["session_date"]: r["tr_index"] for r in tr.to_pylist()}
    days = SESS["session_date"].to_pylist()
    assert level[days[2]] / level[days[1]] == pytest.approx((102.0 + 1.0) / 101.0)


def test_unknown_source_error(store):
    kw = dict(profile="server", store=store, as_of=AS_OF)
    with pytest.raises(UnknownSourceError, match="no such source") as info:
        api.prices(["AAA"], START, END, source="nope", **kw)
    assert info.value.codes == ("nope",)
    assert "AAA" not in str(info.value) and I1 not in str(info.value)
    with pytest.raises(UnknownSourceError) as info:
        api.prices(["AAA"], START, END, precedence=["tiingo", "nope"], **kw)
    assert info.value.codes == ("nope",)
    # declared but holding nothing for AAA: not unknown, just no data
    with pytest.raises(api.NoDataError):
        api.prices(["AAA"], START, END, source="massive", **kw)
    # no gate: every source is read
    out = api.prices(["AAA"], START, END, source="tiingo", **kw)
    assert out["source_code"].to_pylist() == ["tiingo"] * 5


def test_server_profile_unknown_instrument_lists_the_inputs_only(store):
    kw = dict(profile="server", store=store, as_of=AS_OF)
    with pytest.raises(UnknownInstrumentError) as info:
        api.prices(["PRIV", "NOPE"], START, END, **kw)
    assert info.value.inputs == ("NOPE",)  # PRIV's label comes from a user source: read
    assert I2 not in str(info.value)
    out = api.prices(["PRIV"], START, END, **kw)
    assert set(out["instrument_id"].to_pylist()) == {I2}


def test_server_profile_label_resolved_on_the_latest_mapping(store):
    # inputs resolve through the latest mapping (spec 9.3), whatever as_of: AAA names I1 now,
    # even for an as_of before its ticker row starts (nothing was known then: no rows)
    kw = dict(profile="server", store=store)
    out = api.prices(["AAA"], START, END, as_of=datetime(1999, 1, 1, tzinfo=UTC), **kw)
    assert out.num_rows == 0


def test_server_profile_closed_label_names_nothing_even_for_an_earlier_as_of(tmp_path):
    ids = [
        _ident(I1, "source_symbol", "tiingo:AAA", "tiingo"),
        _ident(I1, "ticker", "OLD", "openfigi", valid_to=date(2010, 1, 1)),
        _ident(I1, "ticker", "AAA", "openfigi", valid=date(2010, 1, 1)),
    ]
    prices = [_price("AAA", d, 100.0) for d in SESS["session_date"].to_pylist()]
    with junction_store(tmp_path, prices, ids) as store:
        kw = dict(profile="server", store=store, as_of=AS_OF)
        with pytest.raises(UnknownInstrumentError):
            api.prices(["OLD"], START, END, **kw)
        early = dict(kw, as_of=datetime(2005, 1, 1, tzinfo=UTC))
        with pytest.raises(UnknownInstrumentError):
            api.prices(["OLD"], START, END, **early)
        assert api.prices(["AAA"], START, END, **kw).num_rows == 5


# --- review fixes: scoped server reads, no-data errors -------------------------------------------


def test_none_profile_symbol_without_rows_is_an_error():
    PAYLOADS["EMPTY"] = []
    try:
        with pytest.raises(api.NoDataError, match="no data for \\['EMPTY'\\] from tiingo") as info:
            api.prices(["AAA", "EMPTY"], START, END, adapter=fake_tiingo(), as_of=NOW)
    finally:
        del PAYLOADS["EMPTY"]
    assert info.value.inputs == ("EMPTY",)


def test_none_profile_massive_symbol_without_rows_is_an_error():
    from test_massive import NOW as MASSIVE_NOW
    from test_massive import Recorder, make

    empty = {"status": "OK", "resultsCount": 0, "ticker": "ZZZZ", "adjusted": False}
    adapter = make(Recorder(answer=lambda request: httpx.Response(200, json=empty)))
    with pytest.raises(api.NoDataError, match="from massive"):
        api.prices(
            ["ZZZZ"], date(2026, 11, 16), date(2026, 11, 20), adapter=adapter, as_of=MASSIVE_NOW
        )


@pytest.fixture
def busy_store(tmp_path):
    """I1 has tiingo and massive rows that differ; I2 has tiingo only; I3 (unrelated) has two
    tiingo series that differ on every session (a conflict no precedence settles)."""
    cfg = _config(tmp_path)
    days = SESS["session_date"].to_pylist()
    i3 = "mof:" + "3" * 32
    prices = [_price("AAA", d, 100.0 + i) for i, d in enumerate(days)]
    prices += [_price("AAA", d, 200.0 + i, source="massive") for i, d in enumerate(days)]
    prices += [_price("BBB", d, 20.0 + i) for i, d in enumerate(days)]
    prices += [_price("CCC", d, 30.0 + i) for i, d in enumerate(days)]
    prices += [_price("CCD", d, 40.0 + i) for i, d in enumerate(days)]
    ids = [
        _ident(I1, "source_symbol", "tiingo:AAA", "tiingo"),
        _ident(I1, "source_symbol", "massive:AAA", "massive"),
        _ident(I2, "source_symbol", "tiingo:BBB", "tiingo"),
        _ident(i3, "source_symbol", "tiingo:CCC", "tiingo"),
        _ident(i3, "source_symbol", "tiingo:CCD", "tiingo"),
        _ident(I1, "ticker", "AAA", "openfigi"),
        _ident(I2, "ticker", "BBB", "openfigi"),
        _ident(i3, "ticker", "CCC", "openfigi"),
    ]
    _land(cfg, [(PRICES, prices), (INSTRUMENT_IDENTIFIERS, ids)])
    with Store.open(cfg) as s:
        yield s


def test_server_profile_unrelated_conflict_never_fails_a_request(busy_store):
    kw = dict(profile="server", store=busy_store, as_of=AS_OF)
    out = api.prices(["BBB"], START, END, **kw)
    assert set(out["instrument_id"].to_pylist()) == {I2}


def test_server_profile_same_instrument_conflict_names_the_input_only(busy_store):
    kw = dict(profile="server", store=busy_store, as_of=AS_OF)
    with pytest.raises(api.ApiError, match="pass source=") as info:
        api.prices(["CCC", "BBB"], START, END, **kw)
    message = str(info.value)
    assert "'CCC'" in message and "BBB" not in message
    assert "mof:" not in message and "CCD" not in message and "tiingo:" not in message
    # two sources for AAA: no clash, the default order picks (adapters alphabetically here)
    both = api.prices(["AAA"], START, END, **kw)
    assert both["source_code"].to_pylist() == ["massive"] * 5
    out = api.prices(["AAA"], START, END, source="tiingo", **kw)
    assert out["close"].to_pylist() == [100.0, 101.0, 102.0, 103.0, 104.0]


def test_server_profile_source_leaving_an_input_empty_says_so(busy_store):
    kw = dict(profile="server", store=busy_store, as_of=AS_OF)
    with pytest.raises(api.NoDataError, match="try another source") as info:
        api.prices(
            ["AAA", "BBB"],
            START,
            END,
            source="massive",
            **kw,
        )
    assert info.value.inputs == ("BBB",)


def test_server_profile_symbol_reused_by_another_instrument(tmp_path):
    """tiingo:XYZ names I3 until 2025-06-04, then I2: a request for I2 gets I2's rows only."""
    cfg = _config(tmp_path)
    days = SESS["session_date"].to_pylist()
    i3 = "mof:" + "3" * 32
    switch = date(2025, 6, 4)
    prices = [_price("XYZ", d, 10.0 + i) for i, d in enumerate(days)]
    ids = [
        _ident(i3, "source_symbol", "tiingo:XYZ", "tiingo", valid_to=switch),
        _ident(I2, "source_symbol", "tiingo:XYZ", "tiingo", valid=switch),
        _ident(I2, "ticker", "BBB", "openfigi"),
    ]
    _land(cfg, [(PRICES, prices), (INSTRUMENT_IDENTIFIERS, ids)])
    later = [d for d in days if d >= switch]
    with Store.open(cfg) as store:
        kw = dict(profile="server", store=store, as_of=AS_OF)
        for extra in ({}, {"source": "tiingo"}, {"adjust": "total_return"}):
            out = api.prices(["BBB"], START, END, **kw, **extra)
            assert set(out["instrument_id"].to_pylist()) == {I2}, extra
            assert out["session_date"].to_pylist() == later, extra


# --- final review: precedence across a junction, scoped reads -----------------------------------


class junction_store:
    """A store holding ``prices`` and ``ids`` (a context manager yielding the open store)."""

    def __init__(self, tmp_path, prices, ids, actions=(), undeclared=()):
        self.cfg = _config(tmp_path)
        batches = [(PRICES, prices), (INSTRUMENT_IDENTIFIERS, ids)]
        _land(self.cfg, [*batches, (CORPORATE_ACTIONS, list(actions))], undeclared=undeclared)

    def __enter__(self):
        self.store = Store.open(self.cfg)
        return self.store

    def __exit__(self, *exc):
        self.store.close()


def test_server_profile_precedence_spans_a_junction(tmp_path):
    days = SESS["session_date"].to_pylist()
    prices = [_price("t_x", d, 100.0 + i, source="my_broker") for i, d in enumerate(days[:3])]
    prices += [_price("AAA", d, 500.0 + i, source="massive") for i, d in enumerate(days[2:], 2)]
    ids = [
        _ident(I1, "source_symbol", "my_broker:t_x", "my_broker"),
        _ident(I1, "source_symbol", "massive:AAA", "massive"),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    with junction_store(tmp_path, prices, ids) as store:
        kw = dict(profile="server", store=store, as_of=AS_OF)
        out = api.prices(["AAA"], START, END, precedence=["my_broker", "massive"], **kw)
        assert out["close"].to_pylist() == [100.0, 101.0, 102.0, 503.0, 504.0]
        assert out["source_code"].to_pylist() == ["my_broker"] * 3 + ["massive"] * 2
        tr = api.prices(
            ["AAA"], START, END, adjust="total_return", precedence=["my_broker", "massive"], **kw
        )
        assert tr.num_rows == 5
        # without a precedence the default order spans the same junction; source= filters
        assert api.prices(["AAA"], START, END, **kw).equals(out)
        only = api.prices(["AAA"], START, END, source="massive", **kw)
        assert only["close"].to_pylist() == [502.0, 503.0, 504.0]
        with pytest.raises(TypeError):
            api.prices(["AAA"], START, END, precedence="massive", **kw)


class SpyStore:
    """A store wrapper recording each read_asof (dataset, filters, rows returned)."""

    def __init__(self, store):
        self.store = store
        self.reads: list[tuple[str, dict | None, int]] = []

    def __getattr__(self, name):
        return getattr(self.store, name)

    def read_asof(self, dataset, as_of=None, **kw):
        table = self.store.read_asof(dataset, as_of, **kw)
        self.reads.append((dataset, kw.get("filters"), table.num_rows))
        return table


def test_server_profile_reads_only_the_requested_series(busy_store):
    spy = SpyStore(busy_store)
    kw = dict(profile="server", store=spy, as_of=AS_OF)
    out = api.prices(["BBB"], START, END, adjust="total_return", **kw)
    assert set(out["instrument_id"].to_pylist()) == {I2}
    by_dataset = {name.rsplit("_v", 1)[0]: (f, rows) for name, f, rows in spy.reads}
    assert by_dataset["prices"][0] == {"source_code": ["tiingo"], "source_symbol": ["BBB"]}
    assert all(f is not None for name, f, _ in spy.reads if name.startswith("corporate"))
    assert by_dataset["prices"][1] == 5  # BBB's rows only, never AAA's or CCC's
    assert by_dataset["instrument_identifiers"][0] is None  # the mapping is read first, whole
    assert spy.reads[0][0].startswith("instrument_identifiers")
    assert "index_snapshots" not in by_dataset and "fetch_log" not in by_dataset


def test_server_profile_reads_only_the_requested_actions(store):
    spy = SpyStore(store)
    kw = dict(profile="server", store=spy, as_of=AS_OF)
    api.prices(["42"], START, END, adjust="total_return", **kw)
    (actions,) = [(f, rows) for name, f, rows in spy.reads if name.startswith("corporate")]
    assert actions == ({"source_code": ["tiingo"], "source_symbol": ["BBB"]}, 0)  # not AAA's


# --- user sources: no gate, default precedence (Chantier 2, spec 5.3) ---------------------------


def _two_sources(file_days, massive_days, *, file_code="my_broker"):
    """I1 (ticker AAA): ``file_code`` closes 100+i on ``file_days``, massive 500+i on its own."""
    days = SESS["session_date"].to_pylist()
    prices = [_price("t_x", days[i], 100.0 + i, source=file_code) for i in file_days]
    prices += [_price("AAA", days[i], 500.0 + i, source="massive") for i in massive_days]
    ids = [
        _ident(I1, "source_symbol", f"{file_code}:t_x", file_code),
        _ident(I1, "source_symbol", "massive:AAA", "massive"),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    return prices, ids


def test_effective_precedence_order():
    adapter = SourceInfo(code="massive", licence="x")
    present = {
        "tiingo": dataclasses.replace(adapter, code="tiingo"),
        "massive": adapter,
        "manual": SourceInfo(code="manual", licence="x", origin="operator"),
        "my_broker": FILE_SOURCES["my_broker"],
        "legacy": None,
        "a_file": SourceInfo(code="a_file", licence="x", origin="file"),
        "zz_adapter": dataclasses.replace(adapter, code="zz_adapter"),
    }
    order = ["tiingo", "massive"]
    assert api.effective_precedence((), present, order) == (
        "a_file", "my_broker", "tiingo", "massive", "legacy", "manual", "zz_adapter",
    )  # fmt: skip
    assert api.effective_precedence(["massive", "nope"], present, order) == (
        "massive", "nope", "a_file", "my_broker", "tiingo", "legacy", "manual", "zz_adapter",
    )  # fmt: skip
    assert api.effective_precedence((), {}, order) == ()


def test_user_source_served_without_configuration(tmp_path):
    days = SESS["session_date"].to_pylist()
    prices = [_price("t_x", d, 100.0 + i, source="my_broker") for i, d in enumerate(days)]
    ids = [
        _ident(I1, "source_symbol", "my_broker:t_x", "my_broker"),
        _ident(I1, "ticker", "AAPL", "openfigi"),
    ]
    with junction_store(tmp_path, prices, ids) as s:
        out = api.prices(["AAPL"], START, END, profile="server", store=s)
    assert out["source_code"].to_pylist() == ["my_broker"] * 5
    assert out["close"].to_pylist() == [100.0, 101.0, 102.0, 103.0, 104.0]


def test_unlisted_sources_rank_last(tmp_path):
    prices, ids = _two_sources(range(4), range(2, 5))
    with junction_store(tmp_path, prices, ids) as s:
        kw = dict(profile="server", store=s, as_of=AS_OF)
        out = api.prices(["AAA"], START, END, precedence=["massive"], **kw)
    assert out["source_code"].to_pylist() == ["my_broker"] * 2 + ["massive"] * 3
    assert out["close"].to_pylist() == [100.0, 101.0, 502.0, 503.0, 504.0]


def test_file_first_then_adapters_by_default(tmp_path, monkeypatch):
    prices, ids = _two_sources(range(4), range(2, 5))
    with junction_store(tmp_path, prices, ids) as s:
        kw = dict(profile="server", store=s, as_of=AS_OF)
        for adapters in ("", "massive,tiingo", "tiingo,massive"):
            monkeypatch.setenv(ADAPTER_ENV, adapters)
            out = api.prices(["AAA"], START, END, **kw)
            assert out["source_code"].to_pylist() == ["my_broker"] * 4 + ["massive"], adapters
            assert out["close"].to_pylist() == [100.0, 101.0, 102.0, 103.0, 504.0]


def test_adapters_follow_their_configured_order(tmp_path, monkeypatch):
    days = SESS["session_date"].to_pylist()
    prices = [_price("AAA", d, 100.0 + i) for i, d in enumerate(days)]
    prices += [_price("AAA", d, 500.0 + i, source="massive") for i, d in enumerate(days)]
    ids = [
        _ident(I1, "source_symbol", "tiingo:AAA", "tiingo"),
        _ident(I1, "source_symbol", "massive:AAA", "massive"),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    with junction_store(tmp_path, prices, ids) as s:
        kw = dict(profile="server", store=s, as_of=AS_OF)
        for adapters, first in (("tiingo,massive", "tiingo"), ("massive", "massive")):
            monkeypatch.setenv(ADAPTER_ENV, adapters)
            out = api.prices(["AAA"], START, END, **kw)  # read at call time
            assert out["source_code"].to_pylist() == [first] * 5, adapters


def test_two_unlisted_file_sources_error(tmp_path):
    days = SESS["session_date"].to_pylist()
    prices = [_price("t_x", d, 100.0 + i, source="my_broker") for i, d in enumerate(days)]
    prices += [_price("o_x", d, 300.0 + i, source="other_broker") for i, d in enumerate(days)]
    ids = [
        _ident(I1, "source_symbol", "my_broker:t_x", "my_broker"),
        _ident(I1, "source_symbol", "other_broker:o_x", "other_broker"),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    with junction_store(tmp_path, prices, ids) as s:
        kw = dict(profile="server", store=s, as_of=AS_OF)
        for extra in ({}, {"precedence": ["massive"]}, {"adjust": "total_return"}):
            with pytest.raises(AmbiguousSourceError, match="pass precedence=") as info:
                api.prices(["AAA"], START, END, **kw, **extra)
            assert info.value.codes == ("my_broker", "other_broker")
            message = str(info.value)
            assert "my_broker" in message and "other_broker" in message
            assert "t_x" not in message and "o_x" not in message and I1 not in message
        ordered = api.prices(["AAA"], START, END, precedence=["other_broker"], **kw)
        assert ordered["source_code"].to_pylist() == ["other_broker"] * 5
        one = api.prices(["AAA"], START, END, source="my_broker", **kw)
        assert one["close"].to_pylist() == [100.0, 101.0, 102.0, 103.0, 104.0]


def _spin_off(day, amount, source):
    return dict(
        source_symbol="t_x",
        action_type="spin_off",
        action_seq=0,
        source_action_type="factor_ex",
        announce_date=None,
        record_date=None,
        pay_date=None,
        amount=amount,
        currency="USD",
        amount_basis=None,
        per_share_basis=None,
        ratio_old=None,
        ratio_new=None,
        spinoff_symbol=None,
        known_at_basis="ex_date_assumed",
        valid_date=day,
        known_at=LOADED,
        known_at_kind="published",
        source_code=source,
        source_doc_id=None,
    )


def test_source_choice_picks_the_series(tmp_path):
    """Two sources for one instrument, every session: my_broker records a spin-off (40.0 per
    share, a factor_ex convention) and closes 100, 101, 60, 61, 62; massive closes 200..204
    with no action. Each choice gives that source's own series, the actions included."""
    days = SESS["session_date"].to_pylist()
    mine = [100.0, 101.0, 60.0, 61.0, 62.0]
    theirs = [200.0, 201.0, 202.0, 203.0, 204.0]
    prices = [_price("t_x", d, c, source="my_broker") for d, c in zip(days, mine, strict=True)]
    prices += [_price("AAA", d, c, source="massive") for d, c in zip(days, theirs, strict=True)]
    ids = [
        _ident(I1, "source_symbol", "my_broker:t_x", "my_broker"),
        _ident(I1, "source_symbol", "massive:AAA", "massive"),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    actions = [_spin_off(days[2], 40.0, "my_broker")]
    mine_tr = [1.0, 1.01, 1.0, 61.0 / 60.0, 62.0 / 60.0]  # (60 + 40) / 101 on the ex-date
    theirs_tr = [c / 200.0 for c in theirs]  # never the other source's spin-off
    none = [None] * 5
    # massive winning over my_broker's rows: the dropped spin-off is flagged on its session
    dropped = [None, None, api.ACTION_OF_OTHER_SOURCE_DROPPED, None, None]
    with junction_store(tmp_path, prices, ids, actions) as s:
        kw = dict(profile="server", store=s, as_of=AS_OF)
        for choice, closes, levels, flags in (
            ({"source": "my_broker"}, mine, mine_tr, none),
            ({"source": "massive"}, theirs, theirs_tr, none),  # my_broker's rows not read
            ({"precedence": ["massive"]}, theirs, theirs_tr, dropped),
            ({"precedence": ["my_broker", "massive"]}, mine, mine_tr, none),
            ({}, mine, mine_tr, none),  # the file source first by default
        ):
            raw = api.prices(["AAA"], START, END, **kw, **choice)
            assert raw["close"].to_pylist() == closes, choice
            tr = api.prices(["AAA"], START, END, adjust="total_return", **kw, **choice)
            assert tr["tr_index"].to_pylist() == pytest.approx(levels), choice
            assert tr["flags"].to_pylist() == flags, choice


def test_legacy_undeclared_rows_still_read(tmp_path, monkeypatch):
    """Rows of a code nobody declares (landed before declarations): read, ranked after the
    configured adapters by default (with the rest, alphabetically), and selectable by name."""
    prices, ids = _two_sources(range(4), range(2, 5), file_code="legacy")
    with junction_store(tmp_path, prices, ids, undeclared=["legacy"]) as s:
        kw = dict(profile="server", store=s, as_of=AS_OF)
        assert api.prices(["AAA"], START, END, **kw)["source_code"].to_pylist() == (
            ["legacy"] * 4 + ["massive"]
        )  # neither file nor configured: alphabetical
        monkeypatch.setenv(ADAPTER_ENV, "massive")
        out = api.prices(["AAA"], START, END, **kw)
        assert out["source_code"].to_pylist() == ["legacy"] * 2 + ["massive"] * 3
        only = api.prices(["AAA"], START, END, source="legacy", **kw)
        assert only["close"].to_pylist() == [100.0, 101.0, 102.0, 103.0]
        first = api.prices(["AAA"], START, END, precedence=["legacy"], **kw)
        assert first["source_code"].to_pylist() == ["legacy"] * 4 + ["massive"]


def _dividend(symbol, day, amount, source):
    return dict(
        _spin_off(day, amount, source),
        source_symbol=symbol,
        action_type="cash_dividend_regular",
        source_action_type="divCash",
        per_share_basis="new_share",
    )


@pytest.mark.parametrize("invalid", [0.0, -1.0, float("nan"), float("inf")])
def test_actions_count_only_on_the_sessions_their_source_wins(tmp_path, invalid):
    """A junction over two weeks: my_broker wins 06-02..06-06 (its 06-06 close ``invalid`` is
    not a valid price; ``close`` is not nullable in the contract), massive wins 06-09..06-11.
    Each action counts only when its source holds the first valid price at or after its
    ex-date (total_return's placement)."""
    d = {n: date(2025, 6, n) for n in (2, 3, 4, 5, 6, 7, 8, 9, 10, 11)}
    cal = sessions("XNYS", d[2], d[11])
    close_at = dict(zip(cal["session_date"].to_pylist(), cal["close_utc"].to_pylist(), strict=True))

    def price(symbol, day, close, source):
        return dict(_price("AAA", START, close, source), source_symbol=symbol, valid_date=day,
                    known_at=close_at[day])  # fmt: skip

    mine = {2: 100.0, 3: 101.0, 4: 102.0, 5: 103.0, 6: invalid}  # 06-06: still wins
    theirs = {4: 500.0, 5: 501.0, 6: 502.0, 9: 510.0, 10: 520.0, 11: 530.0}
    prices = [price("t_x", d[n], c, "my_broker") for n, c in mine.items()]
    prices += [price("AAA", d[n], c, "massive") for n, c in theirs.items()]
    ids = [
        _ident(I1, "source_symbol", "my_broker:t_x", "my_broker"),
        _ident(I1, "source_symbol", "massive:AAA", "massive"),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    actions = [
        _dividend("t_x", d[3], 1.0, "my_broker"),  # kept: my_broker wins 06-03
        _dividend("AAA", d[4], 2.0, "massive"),  # dropped: my_broker wins 06-04
        _dividend("AAA", d[7], 3.0, "massive"),  # Saturday -> 06-09, massive's: kept
        _dividend("t_x", d[8], 4.0, "my_broker"),  # Sunday -> 06-09, massive's: dropped
        _dividend("t_x", d[6], 8.0, "my_broker"),  # 06-06 invalid -> 06-09: dropped
        _dividend("AAA", d[6], 6.0, "massive"),  # 06-06 invalid -> 06-09: kept
    ]
    thu = 1.02 * 103.0 / 101.0  # (101 + 1) / 100, then 102 / 101 and 103 / 102
    mon = thu * (510.0 + 3.0 + 6.0) / 103.0  # against Thursday's close, the last valid one
    expected = {
        d[2]: 1.0,
        d[3]: 1.02,
        d[4]: 1.02 * 102.0 / 101.0,
        d[5]: thu,
        d[9]: mon,
        d[10]: mon * 520.0 / 510.0,
        d[11]: mon * 530.0 / 510.0,
    }
    with junction_store(tmp_path, prices, ids, actions) as s:
        kw = dict(profile="server", store=s, as_of=datetime(2025, 6, 16, tzinfo=UTC))
        tr = api.prices(["AAA"], d[2], d[11], adjust="total_return", **kw)
        raw = api.prices(["AAA"], d[2], d[11], **kw)
    assert raw["source_code"].to_pylist() == ["my_broker"] * 5 + ["massive"] * 3
    got = {r["session_date"]: r["tr_index"] for r in tr.to_pylist() if r["tr_index"] is not None}
    assert got == pytest.approx(expected)


def test_a_series_moved_away_raises_no_ambiguity(tmp_path):
    """other_broker's series of I1 was closed to an empty window (the mapping moved it to
    another instrument): only my_broker holds I1, no ``AmbiguousSourceError``."""
    days = SESS["session_date"].to_pylist()
    prices = [_price("t_x", d, 100.0 + i, source="my_broker") for i, d in enumerate(days)]
    prices += [_price("o_x", d, 300.0 + i, source="other_broker") for i, d in enumerate(days)]
    gone = date(2000, 1, 1)
    ids = [
        _ident(I1, "source_symbol", "my_broker:t_x", "my_broker"),
        _ident(I1, "source_symbol", "other_broker:o_x", "other_broker", gone, valid_to=gone),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    with junction_store(tmp_path, prices, ids) as s:
        out = api.prices(["AAA"], START, END, profile="server", store=s, as_of=AS_OF)
    assert out["source_code"].to_pylist() == ["my_broker"] * 5


def _split(symbol, day, source):
    return dict(
        _spin_off(day, None, source),
        source_symbol=symbol,
        action_type="split",
        source_action_type="split",
        currency=None,
        ratio_old=1.0,
        ratio_new=2.0,
    )


def _price_only_file_over_a_split(tmp_path):
    """my_broker (a file source, price-only: no action) wins every session by default with
    closes 100, 101, 51, 52, 53; massive holds the same instrument and a 2:1 split on day 2."""
    days = SESS["session_date"].to_pylist()
    mine = [100.0, 101.0, 51.0, 52.0, 53.0]
    prices = [_price("t_x", d, c, source="my_broker") for d, c in zip(days, mine, strict=True)]
    prices += [_price("AAA", d, c, source="massive") for d, c in zip(days, mine, strict=True)]
    ids = [
        _ident(I1, "source_symbol", "my_broker:t_x", "my_broker"),
        _ident(I1, "source_symbol", "massive:AAA", "massive"),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    return days, junction_store(tmp_path, prices, ids, [_split("AAA", days[2], "massive")])


def test_dropped_action_of_another_source_is_flagged(tmp_path):
    days, store = _price_only_file_over_a_split(tmp_path)
    with store as s:
        kw = dict(profile="server", store=s, as_of=AS_OF, adjust="total_return")
        tr = api.prices(["AAA"], START, END, **kw)
        same = api.prices(["AAA"], START, END, actions_from="winning_source", **kw)
    assert tr.equals(same)
    assert tr["tr_index"].to_pylist() == pytest.approx([1.0, 1.01, 0.51, 0.52, 0.53])
    flags = dict(zip(tr["session_date"].to_pylist(), tr["flags"].to_pylist(), strict=True))
    assert flags == {d: None for d in days} | {days[2]: api.ACTION_OF_OTHER_SOURCE_DROPPED}
    assert api.ACTION_OF_OTHER_SOURCE_DROPPED == "action_of_other_source_dropped"


def test_actions_from_any_applies_every_source_action(tmp_path):
    days, store = _price_only_file_over_a_split(tmp_path)
    with store as s:
        kw = dict(profile="server", store=s, as_of=AS_OF, adjust="total_return")
        tr = api.prices(["AAA"], START, END, actions_from="any", **kw)
        with pytest.raises(ValueError, match="actions_from"):
            api.prices(["AAA"], START, END, actions_from="all", **kw)
    assert tr["tr_index"].to_pylist() == pytest.approx([1.0, 1.01, 1.02, 1.04, 1.06])
    assert tr["flags"].to_pylist() == [None] * 5


# --- chantier 4: instrument lookup (ISIN, qualified tickers, range dates, candidates) ----------


def _lookup_store(tmp_path, ids):
    days = SESS["session_date"].to_pylist()
    prices = [_price("AAA", d, 100.0 + i) for i, d in enumerate(days)]
    prices += [_price("BBB", d, 200.0 + i) for i, d in enumerate(days)]
    base = [
        _ident(I1, "source_symbol", "tiingo:AAA", "tiingo"),
        _ident(I2, "source_symbol", "tiingo:BBB", "tiingo"),
    ]
    return junction_store(tmp_path, prices, base + ids)


def _instruments(table):
    return set(table["instrument_id"].to_pylist())


def test_isin_input_resolves(tmp_path):
    with _lookup_store(tmp_path, [_ident(I1, "isin", "XS0000000AA1", "my_broker")]) as store:
        out = api.prices(["xs0000000aa1"], START, END, profile="server", store=store, as_of=AS_OF)
    assert _instruments(out) == {I1}


def test_qualified_ticker_input_resolves_exactly(tmp_path):
    ids = [
        _ident(I1, "ticker", "RRR", "my_broker"),
        _ident(I1, "ticker", "RRR LN", "openfigi"),
        _ident(I2, "ticker", "RRR", "my_broker"),
        _ident(I2, "ticker", "RRR US", "openfigi"),
    ]
    with _lookup_store(tmp_path, ids) as store:
        kw = dict(profile="server", store=store, as_of=AS_OF)
        assert _instruments(api.prices(["rrr ln"], START, END, **kw)) == {I1}
        assert _instruments(api.prices([" rrr   LN "], START, END, **kw)) == {I1}  # review M3
        assert _instruments(api.prices(["RRR US"], START, END, **kw)) == {I2}
        with pytest.raises(UnknownInstrumentError):
            api.prices(["RRR XX"], START, END, **kw)


def test_dead_ticker_resolves_inside_its_life(tmp_path):
    ids = [_ident(I1, "ticker", "OLD", "my_broker", valid_to=date(2025, 7, 1))]
    with _lookup_store(tmp_path, ids) as store:
        kw = dict(profile="server", store=store, as_of=AS_OF)
        assert _instruments(api.prices(["OLD"], START, END, **kw)) == {I1}
        with pytest.raises(UnknownInstrumentError):
            api.prices(["OLD"], date(2025, 8, 4), date(2025, 8, 8), **kw)


def test_recycled_ticker_names_the_holder_of_the_requested_range(tmp_path):
    ids = [
        _ident(I1, "ticker", "RRR", "my_broker", valid_to=date(2025, 7, 1)),
        _ident(I2, "ticker", "RRR", "my_broker", valid=date(2025, 7, 1)),
    ]
    with _lookup_store(tmp_path, ids) as store:
        kw = dict(profile="server", store=store, as_of=AS_OF)
        assert _instruments(api.prices(["RRR"], START, END, **kw)) == {I1}  # June 2025: the old one
        # a range ending after the reuse: its end decides, the new holder
        assert _instruments(api.prices(["RRR"], START, date(2025, 8, 8), **kw)) == {I2}


def test_ambiguous_lists_candidates(tmp_path):
    ids = [
        _ident(I1, "ticker", "SAME", "my_broker"), _ident(I1, "ticker", "SAME LN", "openfigi"),
        _ident(I1, "export_name", "First Co", "my_broker"),
        _ident(I1, "isin", "GB0000000001", "my_broker"),
        _ident(I2, "ticker", "SAME", "my_broker"), _ident(I2, "ticker", "SAME US", "openfigi"),
        _ident(I2, "export_name", "Second Co", "my_broker"),
    ]  # fmt: skip
    with _lookup_store(tmp_path, ids) as store:
        with pytest.raises(api.AmbiguousInstrumentError) as info:
            api.prices(["SAME"], START, END, profile="server", store=store, as_of=AS_OF)
    exc = info.value
    assert exc.inputs == ("SAME",)
    cands = {c.instrument_id: c for c in exc.candidates["SAME"]}
    assert set(cands) == {I1, I2}
    assert cands[I1].tickers == ("SAME LN",) and cands[I1].name == "First Co"
    assert cands[I1].isin == "GB0000000001" and cands[I2].isin is None
    assert cands[I1].first == date(2000, 1, 1) and cands[I1].last is None
    text = str(exc)
    assert "SAME LN" in text and "Second Co" in text and "qualified ticker" in text
