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
    assert now.repaired == {"prices": 3, "actions": 0, "left_out": 0}
    assert now.prices.schema.equals(api.HISTORY_PRICES_SCHEMA)
    assert raw["close"].to_pylist() == now.prices["close"].to_pylist()
    assert closes(before) == [(100.0, x, None) for x in c]  # as before the repair
    assert before.repaired == {"prices": 0, "actions": 0, "left_out": 0}


def test_a_source_after_a_repair(tmp_path):
    """The old close sent again (another volume) corrects nothing: it is back with its first date,
    and a second repair opens no hole. Only a close the source had not just sent moves the date."""
    base = [_price("AAA", d, 100.0) for d in DAYS]
    repairs = [
        repaired(base[0], at(1), close=800.0),
        repaired(base[0], at(3), close=800.0),
        *(repaired(base[i], at(1), close=800.0) for i in (1, 2)),
        repaired(base[3], at(2), close=800.0),
        repaired(base[4], at(1), close=800.0),
        repaired(base[4], at(3), close=900.0),
    ]
    prices = [
        *base,
        fetched(base[0], at(2), volume=99),
        fetched(base[1], at(2), close=800.0),
        fetched(base[2], at(2), close=120.0),
        fetched(base[3], at(1), close=120.0),
        fetched(base[3], at(3)),
        fetched(base[4], at(2), close=800.0),
        fetched(base[4], at(4), close=800.0, volume=99),
    ]
    c = [CLOSES[d] for d in DAYS]
    with store_of(tmp_path, prices, repairs=repairs) as s:
        now, between = closes(read(s)), closes(read(s, at(2)))
    assert between[0] == (100.0, c[0], None)  # shown at the close: no look-ahead
    assert now == [
        (800.0, c[0], at(3)),
        (800.0, c[1], at(1)),
        (120.0, at(2), None),
        (100.0, at(3), None),  # 100, 120, repaired, 100: two corrections
        (800.0, c[4], at(1)),  # 800 counts from the close by the first repair, not by the source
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
    assert now.repaired == {"prices": 0, "actions": 3, "left_out": 0}
    unsplit = ("dividend", 0.8, CLOSES[DAYS[1]], None)
    assert acts(between) == [("dividend", 0.5, OPENS[DAYS[1]], fix), unsplit]
    assert acts(before) == [("dividend", 2.0, OPENS[DAYS[1]], None), unsplit]


def test_an_action_a_repair_emptied_is_left_out_with_its_mark(tmp_path):
    """Two spin-offs of one day: the repair gives the second its value and empties the first. A
    third, that the source never valued, is left out without a mark."""
    prices = [_price("AAA", d, 100.0) for d in DAYS]

    def spin_off(day, seq, amount):
        kw = dict(action_seq=seq, amount=amount, known_at=OPENS[day])
        return _action("AAA", day, action_type="spin_off", **kw)

    first, second = spin_off(DAYS[1], 0, 3.0), spin_off(DAYS[1], 1, 1.0)
    never = spin_off(DAYS[3], 0, None)
    fixes = [repaired(first, at(1), amount=None), repaired(second, at(1), amount=2.0)]
    with store_of(tmp_path, prices, [first, second, never], repaired_actions=fixes) as s:
        now, before = read(s), read(s, at(1) - SECOND)
    columns = ("ex_date", "action_type", "reason", "repaired_at")
    unvalued = (DAYS[3], "spin_off", "spin_off_unvalued", None)
    assert rows(now.left_out, *columns) == [
        (DAYS[1], "spin_off", "spin_off_unvalued", at(1)),
        unvalued,
    ]
    assert acts(now) == [("dividend", 2.0, OPENS[DAYS[1]], at(1))]
    assert now.repaired == {"prices": 0, "actions": 1, "left_out": 1}
    assert now.left_out.schema.equals(api.HISTORY_LEFT_OUT_SCHEMA)
    assert rows(before.left_out, *columns) == [unvalued]
    assert before.repaired == {"prices": 0, "actions": 0, "left_out": 0}


def test_a_repaired_action_of_another_source_is_left_out_with_its_mark(tmp_path):
    """my_broker's prices win every session, so massive's two actions are dropped: the one a repair
    wrote says so."""
    prices = [_price("t_x", d, 100.0, source="my_broker") for d in DAYS]
    ids = [
        _ident(I1, "source_symbol", "my_broker:t_x", "my_broker"),
        _ident(I1, "source_symbol", "massive:AAA", "massive"),
        _ident(I1, "ticker", "AAA", "openfigi"),
    ]
    split = dict(_split("AAA", DAYS[2], "massive"), known_at=OPENS[DAYS[2]])
    actions = [split, _action("AAA", DAYS[3], "massive")]
    fix = repaired(split, at(1), ratio_new=3.0)
    with store_of(tmp_path, prices, actions, repaired_actions=[fix], ids=ids) as s:
        now = read(s)
    dropped = api.ACTION_OF_OTHER_SOURCE_DROPPED
    assert rows(now.left_out, "ex_date", "source_code", "reason", "repaired_at") == [
        (DAYS[2], "massive", dropped, at(1)),
        (DAYS[3], "massive", dropped, None),
    ]
    assert now.repaired == {"prices": 0, "actions": 0, "left_out": 1}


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


def test_an_added_split_the_calendar_cannot_date_is_known_from_the_repair(tmp_path):
    """Shanghai's calendar starts in 1990: an older ex-date has no open there. The call answers,
    with the repair's own instant, and the other split keeps its open."""
    old = date(1980, 1, 3)
    prices = [_price("AAA", d, 100.0) for d in DAYS]
    fixes = [repaired(_split("AAA", d, "tiingo"), at(1)) for d in (old, DAYS[2])]
    ids = _ids_of(I1, "AAA", valid=date(1970, 1, 1))
    with store_of(tmp_path, prices, repaired_actions=fixes, ids=ids) as s:
        kw = dict(profile="server", store=s, as_of=AS_OF)
        shanghai = api.price_history(["AAA"], old, END, mic="XSHG", **kw)
        unknown = api.price_history(["AAA"], old, END, mic="NOPE", **kw)
        new_york = api.price_history(["AAA"], old, END, **kw)
    opened = datetime(2025, 6, 4, 1, 30, tzinfo=UTC)
    assert acts(shanghai) == [("split", 2.0, at(1), at(1)), ("split", 2.0, opened, at(1))]
    assert acts(unknown) == [("split", 2.0, at(1), at(1))] * 2
    assert acts(new_york) == [
        ("split", 2.0, datetime(1980, 1, 3, 14, 30, tzinfo=UTC), at(1)),
        ("split", 2.0, OPENS[DAYS[2]], at(1)),
    ]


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
    source = None  # (value, mark) as the source's previous version left them
    for row, repair in versions:
        if row["known_at"] > as_of:
            break
        if since is None:
            value, since = row[column], row["known_at"]
        elif row[column] != value:
            if repair:
                value, mark = row[column], row["known_at"]
            elif row[column] == source[0]:
                value, mark = source
            else:
                value, since, mark = row[column], row["known_at"], None
        if not repair:
            source = value, mark
    return value, since, mark


def _without_repairs(versions, column, as_of):
    """The rule for a source alone: the start of the last unbroken run of one value."""
    known = [row for row, _ in versions if row["known_at"] <= as_of]
    since = known[0]["known_at"]
    for before, row in zip(known, known[1:], strict=False):
        if row[column] != before[column]:
            since = row["known_at"]
    return known[-1][column], since, None


def test_the_rule_worked_by_hand_on_the_cases_that_matter():
    c, day = CLOSES[DAYS[0]], DAYS[0]
    for sent, want in {
        "S100 R800 S100": (100.0, c, None),
        "S100 R800 S100 R800": (800.0, c, at(3)),
        "S100 R800 S800": (800.0, c, at(1)),
        "S100 R800 S120": (120.0, at(2), None),
        "S100 S120 R800 S100": (100.0, at(3), None),
        "S100 S120 R800 S120": (120.0, at(1), None),
        "S100 R800 S800 R900 S800": (800.0, c, at(1)),
    }.items():
        versions = [
            (dict(_price("AAA", day, float(x[1:])), **({"known_at": at(n)} if n else {})),
             x[0] == "R")
            for n, x in enumerate(sent.split())
        ]  # fmt: skip
        assert _expected(versions, "close", AS_OF) == want, sent


@pytest.mark.parametrize("seed", range(6))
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
            for table, column, got in (
                (priced, "close", history.prices), (paid, "amount", history.actions)
            ):  # fmt: skip
                day, value = ("session_date", "close") if table is priced else ("ex_date", "value")
                by_day = {r[0]: r[1:] for r in rows(got, day, value, "known_at", "repaired_at")}
                for d, versions in table.items():
                    repairs = [row["known_at"] for row, repair in versions if repair]
                    if d in by_day and as_of < min(repairs, default=AS_OF):
                        assert by_day[d] == _without_repairs(versions, column, as_of)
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


LATER = date(2025, 6, 7)  # after the range, before today


def test_a_ticker_the_end_or_the_start_of_the_range_names_is_decided_there(tmp_path):
    """Another holder inside the range, or today, changes nothing then."""
    ids = [
        _life(I1, "LAST", DAYS[1], DAYS[2]), _life(I2, "LAST", DAYS[3], None),
        _life(I1, "FIRST", date(2000, 1, 1), DAYS[1]), _life(I2, "FIRST", DAYS[1], DAYS[2]),
        _life(I1, "THEN", date(2000, 1, 1), DAYS[1]), _life(I2, "THEN", LATER, None),
        _life(I1, "NOW", DAYS[1], DAYS[2]), _life(I2, "NOW", LATER, None),
    ]  # fmt: skip
    today = datetime.now(UTC).date()
    with _lookup_store(tmp_path, ids) as s:
        assert _find(s, "LAST", START, END) == {I2}
        assert _find(s, "FIRST", START, END) == {I1}
        assert _find(s, "THEN", START, END) == {I1}
        assert _find(s, "NOW", START, today) == {I2}  # a range up to today: its end names
        assert _find(s, "NOW", DAYS[1], END) == {I1}
        # the start alone names, when the end is today and names nobody
        assert _find(s, "FIRST", START, today) == {I1}


def test_a_ticker_reused_since_the_range_names_both_holders(tmp_path):
    """I1 held it inside the range, I2 holds it today and has prices there under its own series:
    those were returned without a word. The range alone finds I1 again."""
    ids = [
        _life(I1, "XYZ", DAYS[1], DAYS[3]), _life(I1, "XYZ US", DAYS[1], DAYS[3]),
        _ident(I1, "export_name", "First Co", "my_broker"),
        _life(I2, "XYZ", LATER, None), _life(I2, "XYZ US", LATER, None),
        _ident(I2, "export_name", "Second Co", "my_broker"),
    ]  # fmt: skip
    with _lookup_store(tmp_path, ids) as s:
        kw = dict(profile="server", store=s, as_of=AS_OF)
        for label in ("XYZ", "xyz us"):
            for call in (api.prices, api.price_history):
                with pytest.raises(api.AmbiguousInstrumentError) as info:
                    call([label, I2], START, END, **kw)
                assert info.value.inputs == (label,)
                held = {c.instrument_id: c.name for c in info.value.candidates[label]}
                assert held == {I1: "First Co", I2: "Second Co"}
        assert "First Co" in str(info.value) and "Second Co" in str(info.value)
        assert _find(s, "XYZ", START, DAYS[2]) == {I1}
        assert _find(s, I2, START, END) == {I2}
        # before anyone held it: today's holder, the only one
        assert _find(s, "XYZ", START, START) == {I2}


@pytest.mark.parametrize(
    "scheme, value, other",
    [
        ("isin", "GB0000000001", "GB0000000002"),
        ("cik", "0000000042", "0000000043"),
        ("share_class_figi", "BBG001FAKS01", "BBG001FAKS02"),
        ("composite_figi", "BBG000FAKC01", "BBG000FAKC02"),
        ("figi", "BBG000FAKF01", "BBG000FAKF02"),
    ],
)
def test_a_label_of_one_issuer_is_today_s_instrument(tmp_path, scheme, value, other):
    """Only a ticker passes from one company to another. These name one issuer: its instrument
    inside the range and today's are two listings or classes of it, and today's answers."""
    ids = [
        _ident(I1, scheme, value, "my_broker", valid=DAYS[1], valid_to=DAYS[3]),
        _ident(I2, scheme, value, "my_broker", valid=LATER),
        _ident(I1, scheme, other, "my_broker", valid=DAYS[1], valid_to=DAYS[3]),
    ]
    with _lookup_store(tmp_path, ids) as s:
        assert _find(s, value, START, END) == {I2}
        assert _find(s, value, START, DAYS[2]) == {I1}
        assert _find(s, other, START, END) == {I1}  # nobody's today: found inside the range


def test_today_s_holder_alone_is_taken(tmp_path):
    """A live listing whose labels start at its export date, also when an older window of its own
    lies inside the range: one company. Two inside and one of them today: still two."""
    ids = [
        _life(I2, "LIVE", LATER, None),
        _life(I1, "BACK", DAYS[1], DAYS[2]), _life(I1, "BACK", LATER, None),
        _life(I1, "BOTH", DAYS[1], DAYS[2]), _life(I2, "BOTH", DAYS[2], DAYS[3]),
        _life(I2, "BOTH", LATER, None),
    ]  # fmt: skip
    with _lookup_store(tmp_path, ids) as s:
        assert _find(s, "LIVE", START, END) == {I2}
        assert _find(s, "BACK", START, END) == {I1}
        with pytest.raises(api.AmbiguousInstrumentError) as info:
            _find(s, "BOTH", START, END)
        assert {c.instrument_id for c in info.value.candidates["BOTH"]} == {I1, I2}


def test_a_closed_window_is_read_on_the_latest_mapping(tmp_path):
    """The rows are those of the three dates: a window corrected since no longer names."""
    first = _life(I1, "GONE", DAYS[1], DAYS[3])
    later = dict(first, valid_to=DAYS[1], known_at=first["known_at"] + SECOND)
    with _lookup_store(tmp_path, [first, later]) as s:
        with pytest.raises(api.UnknownInstrumentError):
            _find(s, "GONE", START, END)
