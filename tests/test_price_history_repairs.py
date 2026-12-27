"""``price_history`` on a store ``market-data repair`` wrote in, and tickers that lived inside the
asked period. Synthetic values."""

from __future__ import annotations

import random
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from open_data_store.contracts.standard.market import (
    CORPORATE_ACTIONS,
    INSTRUMENT_IDENTIFIERS,
    PRICES,
)
from open_data_store.publisher import publish_pending
from open_data_store.reader import Store
from open_data_store.writer.batch import write_batch
from test_api import (
    AS_OF,
    CLOSES,
    END,
    I1,
    I2,
    SESS,
    START,
    _action,
    _close_to,
    _config,
    _ident,
    _ids_of,
    _instruments,
    _land,
    _levels,
    _lookup_store,
    _price,
    _rebuilt,
    _split,
)

from market_data import api
from market_data.repair import command

DAYS = SESS["session_date"].to_pylist()
OPENS = {d: datetime(d.year, d.month, d.day, 13, 30, tzinfo=UTC) for d in DAYS}
SECOND = timedelta(seconds=1)
LAST_CLOSE = CLOSES[DAYS[-1]]


def at(n: int) -> datetime:
    """The n-th instant after the last close of the range (before ``AS_OF``)."""
    return LAST_CLOSE + timedelta(minutes=10 * n)


def fetched(row, when, **changed):
    kw = dict(known_at=when, known_at_kind="collected", known_at_basis="fetch_time")
    return dict(row, **kw, **changed)


def repaired(row, when, **changed):
    return dict(fetched(row, when, **changed), known_at_basis="load_time")


def store_of(tmp_path, prices=(), actions=(), *, repairs=(), repaired_actions=(), ids=None):
    """A store of ``AAA`` (I1); the repairs are landed under the repair tool's own producer name."""
    cfg = _config(tmp_path)
    ids = _ids_of(I1, "AAA") if ids is None else ids
    _land(cfg, [(PRICES, prices), (CORPORATE_ACTIONS, actions), (INSTRUMENT_IDENTIFIERS, ids)])
    for contract, rows in ((PRICES, repairs), (CORPORATE_ACTIONS, repaired_actions)):
        if rows:
            table = pa.Table.from_pylist(list(rows), schema=contract.schema)
            write_batch(contract, table, landing_root=cfg.landing, run_id="r",
                        producer=command.PRODUCER)  # fmt: skip
    assert publish_pending(cfg).exit_code == 0
    return Store.open(cfg)


def read(store, as_of=AS_OF, **kw):
    return api.price_history(["AAA"], START, END, profile="server", store=store, as_of=as_of, **kw)


def rows(table, *columns):
    return [tuple(r[c] for c in columns) for r in table.to_pylist()]


def closes(history):
    return rows(history.prices, "close", "known_at", "repaired_at")


def acts(history):
    return rows(history.actions, "kind", "value", "known_at", "repaired_at")


def test_the_mark_is_the_repair_tools_own():
    assert api.REPAIR_PRODUCER == command.PRODUCER


def test_a_repaired_close_counts_from_the_close_it_replaces(tmp_path):
    base = [_price("AAA", d, 100.0) for d in DAYS]
    first, second, third = at(1), at(2), at(3)
    prices = [
        *base,
        fetched(base[1], first, close=120.0),  # corrected by the source, then repaired
        fetched(base[2], second, close=130.0),  # repaired, then corrected by the source
        fetched(base[4], second, volume=99),  # the volume alone, then repaired
    ]
    repairs = [
        repaired(base[0], first, close=800.0),
        repaired(base[0], second, close=801.0),  # a chain of repairs
        repaired(base[1], second, close=800.0),
        repaired(base[2], first, close=800.0),
        repaired(base[3], first, volume=1),  # no change of what is returned
        repaired(base[4], third, close=800.0),
    ]
    c = [CLOSES[d] for d in DAYS]
    with store_of(tmp_path, prices, repairs=repairs) as s:
        now, before = read(s), read(s, first - SECOND)
        raw = api.prices(["AAA"], START, END, profile="server", store=s, as_of=AS_OF)
    assert closes(now) == [
        (801.0, c[0], second),
        (800.0, first, second),
        (130.0, second, None),
        (100.0, c[3], None),
        (800.0, c[4], third),
    ]
    assert now.repaired == {"prices": 3, "actions": 0}
    assert now.prices.schema.equals(api.HISTORY_PRICES_SCHEMA)
    assert raw["close"].to_pylist() == now.prices["close"].to_pylist()
    assert closes(before) == [(100.0, x, None) for x in c]  # as before the repair
    assert before.repaired == {"prices": 0, "actions": 0}


def test_a_source_after_a_repair(tmp_path):
    """The old close sent again is a change, dated when fetched, and a repair of it takes that
    date. The repaired close sent by the source itself changes nothing."""
    base = [_price("AAA", d, 100.0) for d in DAYS]
    repairs = [repaired(base[i], at(1), close=800.0) for i in range(3)]
    repairs.append(repaired(base[1], at(3), close=800.0))
    prices = [
        *base,
        fetched(base[0], at(2), volume=99),
        fetched(base[1], at(2), volume=99),
        fetched(base[2], at(2), close=800.0),
    ]
    with store_of(tmp_path, prices, repairs=repairs) as s:
        got = closes(read(s))[:3]
    assert got == [
        (100.0, at(2), None),
        (800.0, at(2), at(3)),
        (800.0, CLOSES[DAYS[2]], at(1)),
    ]


def test_one_value_from_two_series_is_the_source_s_when_one_needs_no_repair(tmp_path):
    """The company's two series hold the first session, one repaired to what the other says."""
    ids = [
        _ident(I1, "source_symbol", "tiingo:AAA", "tiingo"),
        _ident(I1, "source_symbol", "tiingo:NEW", "tiingo"),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    wrong = _price("AAA", DAYS[0], 100.0)
    fix = repaired(wrong, at(1), close=800.0)
    for name, others, mark in (("one", [], at(1)), ("two", [_price("NEW", DAYS[0], 800.0)], None)):
        with store_of(tmp_path / name, [wrong, *others], repairs=[fix], ids=ids) as s:
            assert closes(read(s)) == [(800.0, CLOSES[DAYS[0]], mark)]


def test_another_producers_load_time_row_is_no_repair(tmp_path):
    base = [_price("AAA", d, 100.0) for d in DAYS]
    prices = [*base, repaired(base[0], at(1), close=101.0)]  # landed as any producer's
    with store_of(tmp_path, prices) as s:
        assert closes(read(s))[0] == (101.0, at(1), None)


def test_repaired_and_added_actions(tmp_path):
    """A dividend's amount keeps the dividend's date; an added split has the date of an action first
    seen late, and a dividend it converts is repaired with it."""
    base = [_price("AAA", d, 100.0) for d in DAYS]
    dividend = _action("AAA", DAYS[1], amount=2.0, known_at=OPENS[DAYS[1]])
    old_share = _action(
        "AAA", DAYS[3], amount=0.8, per_share_basis="old_share", known_at=CLOSES[DAYS[1]]
    )
    split = _split("AAA", DAYS[3], "tiingo")
    fix, add = at(1), at(2)
    with store_of(
        tmp_path,
        base,
        [dividend, old_share],
        repaired_actions=[repaired(dividend, fix, amount=0.5), repaired(split, add)],
    ) as s:
        now, between, before = read(s), read(s, add - SECOND), read(s, fix - SECOND)
        for as_of, history in ((AS_OF, now), (add - SECOND, between), (fix - SECOND, before)):
            kw = dict(profile="server", store=s, as_of=as_of, adjust="total_return")
            _close_to(_rebuilt(history, "AAA"), _levels(api.prices(["AAA"], START, END, **kw), I1))
    assert acts(now) == [
        ("dividend", 0.5, OPENS[DAYS[1]], fix),
        ("dividend", 0.4, OPENS[DAYS[3]], add),
        ("split", 2.0, OPENS[DAYS[3]], add),
    ]
    assert now.actions.schema.equals(api.HISTORY_ACTIONS_SCHEMA)
    assert now.repaired == {"prices": 0, "actions": 3}
    unsplit = ("dividend", 0.8, CLOSES[DAYS[1]], None)
    assert acts(between) == [("dividend", 0.5, OPENS[DAYS[1]], fix), unsplit]
    assert acts(before) == [("dividend", 2.0, OPENS[DAYS[1]], None), unsplit]


def test_an_action_added_on_a_day_off_is_known_at_the_next_open(tmp_path):
    prices = [_price("AAA", DAYS[0], 100.0)]
    monday = date(2025, 6, 9)
    prices.append(dict(prices[0], valid_date=monday,
                       known_at=datetime(2025, 6, 9, 20, tzinfo=UTC)))  # fmt: skip
    split = _split("AAA", date(2025, 6, 7), "tiingo")
    late = datetime(2025, 6, 10, 9, tzinfo=UTC)
    with store_of(tmp_path, prices, repaired_actions=[repaired(split, late)]) as s:
        kw = dict(profile="server", store=s, as_of=late)
        history = api.price_history(["AAA"], START, monday, **kw)
    assert acts(history) == [("split", 2.0, datetime(2025, 6, 9, 13, 30, tzinfo=UTC), late)]


def _versions(rng, first, content, changes):
    """Up to five later versions of ``first``, by the source or a repair, one per instant."""
    out = [(first, False)]
    for n in sorted(rng.sample(range(1, 9), rng.randrange(6))):
        row, repair = out[-1][0], rng.random() < 0.5
        make = repaired if repair else fetched
        out.append((make(row, at(n), **{rng.choice(content): rng.choice(changes)}), repair))
    return out


def _expected(versions, column, as_of):
    """(value, known_at, repaired_at) by the documented rule, one version at a time."""
    value = since = mark = None
    for row, repair in versions:
        if row["known_at"] > as_of:
            break
        if since is None:
            value, since = row[column], row["known_at"]
        elif row[column] != value:
            value, mark = row[column], row["known_at"] if repair else None
            since = since if repair else row["known_at"]
    return value, since, mark


@pytest.mark.parametrize("seed", range(4))
def test_every_instant_of_random_histories(tmp_path, seed):
    """At each instant where something becomes known and one second before: the closes of
    ``prices``, the dates of the rule worked by hand, nothing dated after ``as_of``, and a repair
    that moves no date."""
    rng = random.Random(seed)
    priced = {
        d: _versions(rng, _price("AAA", d, 100.0), ("close", "close", "volume"), (50.0, 100.0, 200))
        for d in DAYS
    }
    paid = {
        d: _versions(
            rng, _action("AAA", d, amount=1.0, known_at=OPENS[d]), ("amount",), (1.0, 2.0, 3.0)
        )
        for d in DAYS[1:4]
    }

    def of(table, repair):
        return [row for versions in table.values() for row, r in versions if r == repair]

    instants = {r["known_at"] for t in (priced, paid) for vs in t.values() for r, _ in vs}
    with store_of(
        tmp_path, of(priced, False), of(paid, False),
        repairs=of(priced, True), repaired_actions=of(paid, True),
    ) as s:  # fmt: skip
        for as_of in sorted({x - d for x in instants for d in (timedelta(0), SECOND)}):
            history = read(s, as_of, actions_from="any")
            kw = dict(profile="server", store=s, as_of=as_of)
            raw = api.prices(["AAA"], START, END, **kw)
            shared = ["instrument_id", "session_date", "close", "currency", "source_code"]
            assert history.prices.select(shared).equals(raw.select(shared))
            assert rows(history.prices, "session_date", "close", "known_at", "repaired_at") == [
                (d, *_expected(vs, "close", as_of))
                for d, vs in priced.items() if vs[0][0]["known_at"] <= as_of
            ]  # fmt: skip
            assert rows(history.actions, "ex_date", "value", "known_at", "repaired_at") == [
                (d, *_expected(vs, "amount", as_of))
                for d, vs in paid.items() if vs[0][0]["known_at"] <= as_of
            ]  # fmt: skip
            for table in (history.prices, history.actions):
                assert not table.num_rows or pc.max(table["known_at"]).as_py() <= as_of
            if raw.num_rows:
                tr = api.prices(
                    ["AAA"], START, END, adjust="total_return", actions_from="any", **kw
                )
                _close_to(_rebuilt(history, "AAA"), _levels(tr, I1))


# --- a ticker that lived inside the asked period -----------------------------------------------


def _find(store, label, start, end):
    kw = dict(profile="server", store=store, as_of=AS_OF)
    history = api.price_history([label], start, end, **kw)
    assert _instruments(api.prices([label], start, end, **kw)) == _instruments(history.prices)
    return _instruments(history.prices)


def _life(instrument, label, first, end):
    return _ident(instrument, "ticker", label, "my_broker", valid=first, valid_to=end)


def test_a_ticker_that_lived_inside_the_range_is_found(tmp_path):
    ids = [
        _life(I1, "DEAD", DAYS[1], DAYS[3]),
        _life(I2, "VOID", DAYS[2], DAYS[2]),  # an empty window names nothing
    ]
    with _lookup_store(tmp_path, ids) as s:
        assert _find(s, "DEAD", START, END) == {I1}
        assert _find(s, "DEAD", DAYS[2], END) == {I1}  # open on the first day only
        assert _find(s, "DEAD", START, DAYS[1]) == {I1}  # on the last day only
        for label, start, end in [
            ("DEAD", DAYS[3], END),  # its last day is the one before ``valid_to``
            ("DEAD", START, START),
            ("VOID", START, END),
            ("NOPE", START, END),
        ]:
            with pytest.raises(api.UnknownInstrumentError) as info:
                _find(s, label, start, end)
            assert info.value.inputs == (label,)


def test_two_holders_inside_the_range_are_ambiguous(tmp_path):
    ids = [_life(I1, "TWO", DAYS[1], DAYS[2]), _life(I2, "TWO", DAYS[2], DAYS[3])]
    with _lookup_store(tmp_path, ids) as s:
        with pytest.raises(api.AmbiguousInstrumentError) as info:
            _find(s, "TWO", START, END)
        assert {c.instrument_id for c in info.value.candidates["TWO"]} == {I1, I2}
        assert _find(s, "TWO", START, DAYS[1]) == {I1}


def test_a_ticker_one_of_the_three_dates_names_is_decided_there(tmp_path):
    """Another holder inside the range changes nothing when the end, the start or today names."""
    held = date(2025, 6, 7)
    ids = [
        _life(I1, "LAST", DAYS[1], DAYS[2]), _life(I2, "LAST", DAYS[3], None),
        _life(I1, "FIRST", date(2000, 1, 1), DAYS[1]), _life(I2, "FIRST", DAYS[1], DAYS[2]),
        _life(I1, "NOW", DAYS[1], DAYS[2]), _life(I2, "NOW", held, None),
    ]  # fmt: skip
    with _lookup_store(tmp_path, ids) as s:
        assert _find(s, "LAST", START, END) == {I2}
        assert _find(s, "FIRST", START, END) == {I1}
        assert _find(s, "NOW", START, END) == {I2}


def test_a_closed_window_is_read_on_the_latest_mapping(tmp_path):
    """The rows are those of the three dates: a window corrected since no longer names."""
    first = _life(I1, "GONE", DAYS[1], DAYS[3])
    later = dict(first, valid_to=DAYS[1], known_at=first["known_at"] + SECOND)
    with _lookup_store(tmp_path, [first, later]) as s:
        with pytest.raises(api.UnknownInstrumentError):
            _find(s, "GONE", START, END)
