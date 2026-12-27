from datetime import UTC, date, datetime, timedelta

import pytest
from repair_rows import (
    AS_OF,
    CODE,
    ONE,
    TWO,
    action,
    actions,
    identifier,
    identifiers,
    mapped,
    order,
    price,
    prices,
    true_close,
    weekdays,
)  # fmt: skip

from market_data.repair.apply import plan_repair
from market_data.repair.draft import draft

F = 2.71828
DAYS = weekdays(date(2004, 1, 5), 200)
TRUE = [true_close(i) for i in range(200)]
LO, HI = 50, 150  # the wrong stretch, HI excluded


def stored(factor=F, lo=LO, hi=HI, days=DAYS, digits=4, **over):
    """The true closes, divided by ``factor`` in the stretch, with the vendor's decimals."""
    return [
        price(d, round(c / factor, digits) if lo <= i < hi else c, **over)
        for i, (d, c) in enumerate(zip(days, TRUE, strict=True))
    ]


def span(lo=LO, hi=HI, **over):
    return order(from_=DAYS[lo].isoformat(), to=DAYS[hi - 1].isoformat(), **over)


def code_or_none(*a):
    return run(*a).refused.get(0)


def run(orders, rows=None, acts=(), ids=None):
    orders = orders if isinstance(orders, list) else [orders]
    return draft(orders, prices(rows or stored()), actions(acts), identifiers(ids))


def code(*a, **k):
    out = run(*a, **k)
    assert out.lines == []
    return out.refused.get(0)


def test_a_wrong_scale_comes_back_to_the_cent():
    out = run(span())
    assert out.refused == {}
    assert {x.valid_date: x.new_value for x in out.lines} == dict(
        zip(DAYS[LO:HI], TRUE[LO:HI], strict=True)
    )
    note = out.evidence[0]
    assert (note["rows"], note["not_rounded"]) == (100, 0)
    assert note["shares"]["close"]["before"] < 0.5 and note["shares"]["close"]["after"] == 1.0
    # and what it writes is what ``apply`` accepts
    assert plan_repair(out.lines, prices(stored()), identifiers(), AS_OF).num_rows == 100


def test_before_decimals_the_grid_is_in_64ths():
    days = weekdays(date(1998, 1, 5), 200)
    true = [round(c * 16) / 16 for c in TRUE]
    rows = [
        price(d, round(c / F, 4) if LO <= i < HI else c)
        for i, (d, c) in enumerate(zip(days, true, strict=True))
    ]
    out = run(order(from_=days[LO].isoformat(), to=days[HI - 1].isoformat()), rows)
    assert [x.new_value for x in out.lines] == true[LO:HI]


def test_a_scale_already_right_is_refused():
    assert code(span(), stored(1.0)) == "scale_not_shown"


def test_a_repair_drafted_again_after_its_publication_is_refused():
    late = AS_OF + timedelta(days=30)
    done = [{**r, "known_at": late} if LO <= i < HI else r for i, r in enumerate(stored(1.0))]
    assert code(span(), done) == "changed_since_scan"


@pytest.mark.parametrize("factor", [F, 8.0])
@pytest.mark.parametrize("lo, hi", [(LO - 1, HI), (LO + 1, HI), (LO, HI + 1), (LO, HI - 1)])
def test_a_range_one_day_off_is_refused(factor, lo, hi):
    o = span(lo, hi, factor=factor, evidence="read by hand")
    assert code(o, stored(factor)) == "edge_not_closed"


def test_a_day_looked_at_by_the_operator_passes():
    o = span(LO + 1, HI, reviewed_days=[DAYS[LO + 1].isoformat()])
    assert run(o).refused == {}


def test_an_excepted_day_is_left_alone_and_its_edges_are_checked():
    rows = stored()
    rows[70] = price(DAYS[70], TRUE[70])
    assert code(span(), rows) == "jump_inside"
    out = run(span(except_=[DAYS[70].isoformat()]), rows)
    assert out.refused == {} and DAYS[70] not in {x.valid_date for x in out.lines}


@pytest.mark.parametrize("n", [1, 2, 5])
@pytest.mark.parametrize("factor", [F, 8.0])
def test_right_days_forgotten_inside_the_range(factor, n):
    rows = stored(factor)
    for i in range(70, 70 + n):
        rows[i] = price(DAYS[i], TRUE[i])
    assert code(span(factor=factor, evidence="read by hand"), rows) == "jump_inside"


@pytest.mark.parametrize("n", [1, 2])
@pytest.mark.parametrize("factor", [1.07, 1.3, 1.62217, 0.61661, 0.8959])
def test_right_days_forgotten_under_a_small_factor(factor, n):
    """The right days multiplied can land on the grid by chance: the move in and out tells."""
    for at in range(60, 140, 7):
        rows = stored(factor)
        for i in range(at, at + n):
            rows[i] = price(DAYS[i], TRUE[i])
        assert code(span(factor=factor), rows) == "jump_inside", at


@pytest.mark.parametrize("n", [1, 3])
@pytest.mark.parametrize("factor", [0.99554, 1.02134, 1.00462])
def test_right_days_forgotten_under_a_factor_near_one(factor, n):
    """No move shows it: a day right as stored and off the grid once multiplied does."""
    ends = [DAYS[LO].isoformat(), DAYS[HI - 1].isoformat()]
    o = span(factor=factor, reviewed_days=ends)
    assert run(o, stored(factor, digits=6)).refused == {}
    missed = 0
    for at in range(60, 140, 4):
        rows = stored(factor, digits=6)
        for i in range(at, at + n):
            rows[i] = price(DAYS[i], TRUE[i])
        missed += code_or_none(o, rows) != "jump_inside"
    assert missed <= 10  # of 20: chance puts some days back on the grid


def test_a_day_whose_own_move_hides_the_factor():
    """The share falls that day by about the factor and stays there: no jump going in, the grid and
    the way out still tell."""
    f, at = 1.07, 100
    level = [c * 0.955 if i >= at else c for i, c in enumerate(TRUE)]
    rows = [
        price(d, round(round(c, 2) / f, 4) if LO <= i < HI else round(c, 2))
        for i, (d, c) in enumerate(zip(DAYS, level, strict=True))
    ]
    assert run(span(factor=f), rows).refused == {}
    right = next(
        c
        for c in (round(level[at] + k / 100, 2) for k in range(20))
        if abs(c * f * 100 - round(c * f * 100)) > 0.3
    )
    rows[at] = price(DAYS[at], right)
    assert code(span(factor=f), rows) == "jump_inside"


def test_a_spike_the_grid_finds_wrong_as_stored_is_the_shares_own():
    rows = stored()
    rows[100] = price(DAYS[100], round(round(TRUE[100] * 2.5, 2) / F, 4))
    assert run(span(), rows).refused == {}


@pytest.mark.parametrize("factor", [F, 0.125])
def test_a_real_crash_inside_the_range_is_the_shares_own(factor):
    rows = [
        {**r, "close": round(round(TRUE[i] / 3, 2) / (factor if i < HI else 1), 4)}
        if i >= 100
        else r
        for i, r in enumerate(stored(factor))
    ]
    assert run(span(factor=factor, evidence="read by hand"), rows).refused == {}


def test_a_day_really_far_from_its_neighbours_is_for_the_operator():
    """A whole factor: the grid cannot tell a real spike from a day already right."""
    rows = stored(8.0)
    rows[100] = price(DAYS[100], round(TRUE[100] * 4 / 8, 4))
    o = span(factor=8.0, evidence="read by hand")
    assert code(o, rows) == "jump_inside"
    out = run({**o, "reviewed_days": [DAYS[100].isoformat()]}, rows)
    assert out.refused == {}
    day = DAYS[100].isoformat()
    assert out.evidence[0]["right_inside"] == [{"first": day, "last": day, "reviewed": True}]


@pytest.mark.parametrize("given, true", [(2 * F, F), (F / 2, F), (16.0, 8.0), (1 / 5, 1 / 15)])
def test_a_wrong_multiple_of_the_right_factor(given, true):
    o = span(factor=given, evidence="read by hand")
    assert code(o, stored(true, digits=6)) in ("edge_not_closed", "scale_not_shown")


def test_a_whole_series_has_no_edge_to_judge_the_factor():
    rows = stored(F, 0, 200)
    o = order(to=DAYS[-1].isoformat())
    assert code(o, rows) == "no_edge"
    assert run({**o, "evidence": "another source agrees"}, rows).refused == {}


def test_a_split_on_the_edge_is_the_stores_own():
    """Closes 15 times too high up to a one-for-fifteen split: no jump as stored, and the split
    explains the one the repair makes."""
    rows = [price(d, round(c * 15, 2)) for d, c in zip(DAYS, TRUE, strict=True)]
    split = [action(DAYS[100], "split", ratio_old=15.0, ratio_new=1.0)]
    o = order(to=DAYS[99].isoformat(), factor=1 / 15)
    assert code(o, rows, split) == "grid_cannot_tell"  # stored closes are on the grid already
    out = run({**o, "evidence": "the split is real"}, rows, split)
    assert out.refused == {}
    assert out.lines[0].new_value == TRUE[0]
    assert out.lines[0].reason.endswith("| the split is real")
    assert code({**o, "evidence": "x"}, rows) == "edge_not_closed"  # without the split


def test_two_ranges_that_touch_are_judged_together():
    rows = [
        price(d, round(c / (F if i < 100 else 5.3719), 4) if i < 150 else c)
        for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True))
    ]
    first, second = order(to=DAYS[99].isoformat()), span(100, 150, factor=5.3719)
    assert run([first, second], rows).refused == {}
    assert code(first, rows) == "edge_not_closed"  # its neighbour is still on another scale


def test_ranges_that_overlap_are_refused():
    assert "overlapping_orders" in run([span(), span(60, 70)]).refused.values()


def test_a_factor_near_one_needs_the_edges_looked_at():
    f = 1.00462
    rows = stored(f, 0, HI, digits=6)
    o = order(to=DAYS[HI - 1].isoformat(), factor=f)
    assert code(o, rows) == "edge_not_closed"
    assert run({**o, "reviewed_days": [DAYS[HI - 1].isoformat()]}, rows).refused == {}


def test_a_factor_with_too_few_digits_fails_and_says_by_how_much():
    out = run(span(factor=2.71))
    assert out.refused == {0: "scale_not_shown"}
    assert out.evidence[0]["shares"]["close"]["after"] < 0.9


@pytest.mark.parametrize(
    "o, rows",
    [
        (span(), stored(currency="EUR")),
        (span(LO, LO + 29), stored(hi=LO + 29)),
        (span(factor=8.0), stored(8.0)),
    ],
    ids=["another currency", "29 closes", "a whole factor"],
)
def test_where_the_grid_is_silent_evidence_is_needed(o, rows):
    assert code(o, rows) == "grid_cannot_tell"
    assert run({**o, "evidence": "read by hand"}, rows).refused == {}


def test_evidence_does_not_waive_a_share_that_can_be_judged():
    assert code(span(factor=3.0, evidence="sure")) == "scale_not_shown"


def test_a_row_is_rounded_whole_or_not_at_all():
    rows = stored(high=None)
    rows[60]["high"] = round(rows[60]["close"] + 1.23457, 5)
    out = run(span(fields=["close", "high"], evidence="one high only"), rows)
    assert out.refused == {} and out.evidence[0]["not_rounded"] == 1
    close = next(x for x in out.lines if x.valid_date == DAYS[60] and x.field == "close")
    assert close.new_value == rows[60]["close"] * F


def test_another_series_of_the_company_in_the_range():
    ids = [mapped(), mapped(ONE, "S2"), mapped(TWO, "S3")]
    rows = stored() + [price(d, 12.34, s) for d in DAYS[60:64] for s in ("S2", "S3")]
    out = run(span(), rows, ids=ids)
    assert out.refused == {0: "range_spans_series"}
    assert out.evidence[0]["detail"] == {
        "S2": {"days": 4, "first": DAYS[60].isoformat(), "last": DAYS[63].isoformat()}
    }
    ok = run(span(other_series=["S2"]), rows, ids=ids)
    assert ok.refused == {} and {x.source_symbol for x in ok.lines} == {"S1"}


def test_a_ticker_two_companies_share_is_never_chosen():
    ids = [mapped(), mapped(TWO, "S2"), identifier(ONE, "ticker", "XYZ US"),
           identifier(TWO, "ticker", "XYZ")]  # fmt: skip
    o = span(ticker="XYZ", instrument_id=None, source_symbol=None)
    out = run(o, ids=ids)
    assert out.refused == {0: "identity_missing"} and out.lines == []
    assert out.evidence[0]["carriers"] == [
        {"instrument_id": ONE, "series": ["my_broker:S1"]},
        {"instrument_id": TWO, "series": ["my_broker:S2"]},
    ]
    assert code(span(instrument_id=TWO), ids=ids) == "instrument_mismatch"


@pytest.mark.parametrize(
    "o, want",
    [
        (span(as_of=None), "identity_missing"),
        (span(as_of="2026-11-01T00:00:00"), "malformed_order"),
        (span(factor=None), "malformed_order"),
        (span(factor=1), "malformed_order"),
        (span(series="S2"), "malformed_order"),
        (span(facto=2), "malformed_order"),
        (span(kind="other"), "malformed_order"),
        (span(why=" "), "malformed_order"),
        (order(), "malformed_order"),
        (order(kind="drop", factor=None), "removal_not_supported"),
        (order(kind="nosplit", factor=None), "removal_not_supported"),
        (order(kind="once", factor=None), "removal_not_supported"),
        (order(kind="hole", factor=None), "not_a_repair"),
        (order(kind="fx", factor=None), "not_a_repair"),
        (order(from_="1999-01-01", to="1999-02-01"), "row_missing"),
        ("text", "malformed_order"),
    ],
)
def test_orders_that_are_refused(o, want):
    assert code(o) == want


DAY = DAYS[20].isoformat()


def cash(amount=0.4, seq=0, kind="cash_dividend_regular", **over):
    return action(DAYS[20], kind, amount=amount, currency="USD", action_seq=seq,
                  per_share_basis="new_share", **over)  # fmt: skip


def test_an_amount_a_spin_off_and_a_basis():
    acts = [cash(), cash(3.0, kind="spin_off")]
    o = order(kind="cash", day=DAY, factor=2.0, action_type="cash_dividend_regular")
    one = run(o, acts=acts)
    assert [(x.field, x.old_value, x.new_value) for x in one.lines] == [("amount", 0.4, 0.8)]
    spin = run(order(kind="spin", day=DAY, factor=0.5), acts=acts)
    assert [(x.action_type, x.new_value) for x in spin.lines] == [("spin_off", 1.5)]
    o = order(kind="basis", day=DAY, factor=None, action_type="spin_off")
    assert [x.new_value for x in run(o, acts=acts).lines] == ["old_share"]


SPUN = {"source_code": CODE, "source_symbol": "N1", "instrument_id": TWO}
SPIN_IDS = [mapped(), mapped(TWO, "N1")]
AT = 20  # the day of DAY


def spin(amount=None, seq=0, **over):
    return action(DAYS[AT], "spin_off", action_seq=seq, amount=amount,
                  **{"currency": "USD", "per_share_basis": "old_share", **over})  # fmt: skip


def parted(lost, extra=(), first=0):
    """The share loses ``lost`` on DAY; N1, spun off, closes at 14.0 then 15.0 from ``first``."""
    own = [price(d, c if i < AT else round(c - lost, 2))
           for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True))]  # fmt: skip
    new = [price(d, 14.0 + i, "N1") for i, d in enumerate(DAYS[AT + first : AT + first + 2])]
    return [*own, *new, *extra]


def value(seq=0, **over):
    base = {"day": DAY, "factor": None, "action_seq": seq, "spun_off": SPUN, "shares_per_old": 0.5}
    return order(kind="spin_value", **{**base, **over})


def typed(amount, seq=0, **over):
    o = value(seq, spun_off=None, shares_per_old=None, evidence="the 10-K, page 3", **over)
    return {**o, "amount": amount}


def spin_run(orders, rows, acts, ids=None):
    return run(orders, rows, acts, ids or SPIN_IDS)


def cells(out):
    assert out.refused == {}, out.evidence
    return [(x.action_seq, x.field, x.old_value, x.new_value) for x in out.lines]


def test_a_spin_off_value_from_the_store():
    out = spin_run(value(), parted(7.0), [spin(currency=None)])
    assert cells(out) == [(0, "amount", None, 7.0), (0, "currency", None, "USD")]
    (note,) = out.evidence
    assert abs(note["move_after"]) < 0.02 < 0.15 < abs(note["move_before"])
    assert note["without_value"] == []
    assert cells(spin_run(value(), parted(7.0), [spin(3.0)])) == [(0, "amount", 3.0, 7.0)]


def test_the_first_close_of_the_share_spun_off():
    late = weekdays(DAYS[AT], 10)
    for n, want in ((3, None), (5, None), (6, "no_first_close")):
        assert (late[n] - DAYS[AT]).days == {3: 3, 5: 7, 6: 8}[n]
        out = spin_run(value(), parted(7.0, first=n), [spin()])
        assert out.refused.get(0) == want
    before = [price(DAYS[AT - 1], 99.0, "N1")]  # when issued: not a first close
    assert cells(spin_run(value(), parted(7.0, before), [spin()]))[0][3] == 7.0
    elsewhere = [mapped(), mapped("mof:" + "3" * 32, "N1")]
    assert spin_run(value(), parted(7.0), [spin()], elsewhere).refused == {0: "instrument_mismatch"}
    rows = [{**r, "currency": "EUR"} if r["source_symbol"] == "N1" else r for r in parted(7.0)]
    assert spin_run(value(), rows, [spin()]).refused == {0: "other_currency"}
    rows = [{**r, "known_at": AS_OF + timedelta(days=1)} if r["source_symbol"] == "N1" else r
            for r in parted(7.0)]  # fmt: skip
    assert spin_run(value(), rows, [spin()]).refused == {0: "changed_since_scan"}


def test_a_spin_off_value_from_a_source_or_unknown():
    out = spin_run(typed(7.0), parted(7.0), [spin()])
    assert cells(out) == [(0, "amount", None, 7.0)]
    assert out.lines[0].reason.endswith("| the 10-K, page 3")
    # a value that belongs to nobody: the day is right without it
    out = spin_run(typed(None), parted(0.0), [spin(7.0)])
    assert cells(out) == [(0, "amount", 7.0, None)]
    assert out.evidence[0]["without_value"] == [0]
    assert spin_run(typed(None), parted(0.0), [spin()]).refused == {0: "already_right"}


def test_a_value_moved_between_two_rows_is_judged_as_one_day():
    """Seq 0 holds what belongs to seq 1, too small; its own is one dollar."""
    acts, rows = [spin(5.0), spin(seq=1)], parted(8.0)
    move = [typed(1.0), value(seq=1)]
    assert spin_run(move[0], rows, acts).refused == {0: "value_not_shown"}
    out = spin_run(move, rows, acts)
    assert cells(out) == [(0, "amount", 5.0, 1.0), (1, "amount", None, 7.0)]
    assert out.evidence[0]["move_after"] == out.evidence[1]["move_after"]
    left = spin_run([typed(None), value(seq=1)], rows, acts)
    assert cells(left) == [(0, "amount", 5.0, None), (1, "amount", None, 7.0)]
    assert left.evidence[1]["without_value"] == [0]


def test_a_spin_off_value_must_show_in_the_closes():
    acts = [spin(6.0)]
    assert spin_run(typed(70.0), parted(7.0), acts).refused == {0: "value_not_shown"}
    assert spin_run(typed(2.0), parted(7.0), acts).refused == {0: "value_not_shown"}
    seen = typed(2.0, reviewed_days=[DAY])
    assert cells(spin_run(seen, parted(7.0), acts)) == [(0, "amount", 6.0, 2.0)]
    alone = [r for r in parted(7.0) if r["source_symbol"] == "N1" or r["valid_date"] >= DAYS[AT]]
    assert spin_run(typed(7.0), alone, acts).refused == {0: "value_not_shown"}  # nothing before


def test_a_basis_is_needed_beside_a_split():
    split = action(DAYS[AT], "split", ratio_old=1.0, ratio_new=2.0)
    rows = [price(d, c if i < AT else round((c - 7.0) / 2, 2))
            for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True))]  # fmt: skip
    bare = spin(per_share_basis=None)
    assert spin_run(typed(7.0), rows, [split, bare]).refused == {0: "basis_missing"}
    assert spin_run(typed(7.0), rows, [split, spin()]).refused == {}
    assert spin_run(typed(7.0), parted(7.0), [bare]).refused == {}


@pytest.mark.parametrize("kind", ["split", "stock_dividend"])
def test_new_shares_the_same_day_are_counted_as_a_reader_does(kind):
    more = action(DAYS[AT], kind, ratio_old=1.0, ratio_new=2.0)
    rows = [price(d, c if i < AT else round((c - 7.0) / 2, 2))
            for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True))]  # fmt: skip
    out = spin_run(typed(7.0), rows, [more, spin()])
    assert out.refused == {} and abs(out.evidence[0]["move_after"]) < 0.02
    assert spin_run(typed(70.0), rows, [more, spin()]).refused == {0: "value_not_shown"}
    bare = spin(3.0, per_share_basis=None)
    assert spin_run(typed(7.0), rows, [more, bare]).refused == {0: "basis_missing"}
    # nothing is credited: no basis is needed
    assert spin_run(typed(None, reviewed_days=[DAY]), rows, [more, bare]).refused == {}


def test_a_value_from_the_store_is_per_old_share():
    split = action(DAYS[AT], "split", ratio_old=2.0, ratio_new=1.0)
    rows = [price(d, c if i < AT else round((c - 7.0) * 2, 2))
            for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True))]  # fmt: skip
    rows += [price(DAYS[AT], 14.0, "N1")]
    acts = [split, spin(3.0, per_share_basis="new_share")]
    assert spin_run(value(), rows, acts).refused == {0: "basis_not_old_share"}
    basis = order(kind="basis", day=DAY, factor=None, action_type="spin_off", action_seq=0)
    out = spin_run([value(), basis], rows, acts)
    assert out.refused == {} and abs(out.evidence[0]["move_after"]) < 0.02
    alone = [spin(per_share_basis="new_share")]  # without a split, one share is one share
    assert spin_run(value(), parted(7.0), alone).refused == {}


def test_two_spin_offs_and_a_reverse_split_the_same_day():
    """One row holds the other's value, and the empty one does not say per which share."""
    split = action(DAYS[AT], "split", ratio_old=1.0, ratio_new=0.5)
    rows = [price(d, c if i < AT else round((c - 8.0) * 2, 2))
            for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True))]  # fmt: skip
    rows += [price(DAYS[AT], 14.0, "N1")]
    acts = [split, spin(4.5), spin(seq=1, per_share_basis=None)]
    out = spin_run([typed(1.0), value(seq=1)], rows, acts)
    assert cells(out) == [
        (0, "amount", 4.5, 1.0),
        (1, "amount", None, 7.0),
        (1, "per_share_basis", None, "old_share"),
    ]
    assert abs(out.evidence[0]["move_after"]) < 0.02
    unknown = spin_run([typed(None), value(seq=1)], rows, acts)
    assert unknown.refused == {} and unknown.evidence[0]["without_value"] == [0]


def test_only_what_a_reader_credits_counts_that_day():
    rows = parted(7.0)
    only_currency = spin_run(typed(7.0), rows, [spin(7.0, currency=None)])
    assert cells(only_currency) == [(0, "currency", None, "USD")]
    for other in (
        action(DAYS[AT], "cash_dividend_special", amount=30.0, currency="EUR"),
        action(DAYS[AT], "cash_dividend_special", amount=30.0),
        action(DAYS[AT], "rights", amount=30.0, currency="USD"),
    ):
        assert spin_run(typed(7.0), rows, [spin(), other]).refused == {}
    assert spin_run(typed(7.0), rows, [spin(3.0, currency="EUR")]).refused == {0: "other_currency"}


def test_two_ex_dates_between_the_same_closes_are_taken_in_order():
    """DAY is a Monday: a split on the Saturday, the spin-off on the Sunday, per new share."""
    saturday, sunday = (DAYS[AT] - timedelta(days=n) for n in (2, 1))
    split = action(saturday, "split", ratio_old=1.0, ratio_new=2.0)
    parting = {**spin(per_share_basis="old_share"), "valid_date": sunday}
    rows = [price(d, c if i < AT else round(c / 2 - 3.5, 2))
            for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True))]  # fmt: skip
    out = spin_run(typed(3.5, day=sunday.isoformat()), rows, [split, parting])
    assert out.refused == {} and abs(out.evidence[0]["move_after"]) < 0.02
    # a line of another date in the gap counts too: here the split comes with the file
    add = order(
        kind="split", day=saturday.isoformat(), reviewed_days=[saturday.isoformat()], factor=2.0
    )
    both = spin_run([typed(3.5, day=sunday.isoformat()), add], rows, [parting])
    assert both.refused == {} and both.evidence[0]["move_after"] == out.evidence[0]["move_after"]


def test_a_typed_amount_goes_by_the_basis_of_its_row():
    split = action(DAYS[AT], "split", ratio_old=1.0, ratio_new=2.0)
    rows = [price(d, c if i < AT else round(c / 2 - 3.5, 2))
            for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True))]  # fmt: skip
    out = spin_run(typed(3.5), rows, [split, spin(per_share_basis="new_share")])
    assert out.refused == {} and abs(out.evidence[0]["move_after"]) < 0.02
    # beside a split, a reader leaves out what has no basis: 30.0 credits nothing
    lost = action(DAYS[AT], "cash_dividend_special", amount=30.0, currency="USD")
    more = spin_run(typed(3.5), rows, [split, spin(per_share_basis="new_share"), lost])
    assert more.refused == {} and more.evidence[0]["move_after"] == out.evidence[0]["move_after"]


def test_closes_that_are_no_price_are_passed_over():
    rows = parted(7.0)
    bad = [{**r, "close": float("nan")} if r["source_symbol"] == "N1" and
           r["valid_date"] == DAYS[AT] else r for r in rows]  # fmt: skip
    assert cells(spin_run(value(reviewed_days=[DAY]), bad, [spin()]))[0][3] == 7.5
    bad = [{**r, "close": 0.0} if r["source_symbol"] == "S1" and
           r["valid_date"] in (DAYS[AT - 1], DAYS[AT]) else r for r in rows]  # fmt: skip
    assert spin_run(typed(7.0), bad, [spin()]).refused == {}


def test_a_stored_value_is_rounded_to_what_a_person_would_write():
    rows = [r for r in parted(0.3) if r["source_symbol"] == "S1"] + [price(DAYS[AT], 3.0, "N1")]
    assert cells(spin_run(value(shares_per_old=0.1), rows, [spin()]))[0][3] == 0.3


def test_spin_off_values_that_are_refused():
    rows = parted(7.0)
    given = [spin(ratio_old=2.0, ratio_new=1.0)]
    assert spin_run(value(), rows, given).refused == {}
    assert spin_run(value(shares_per_old=0.25), rows, given).refused == {0: "ratio_differs"}
    assert spin_run(value(seq=1), rows, given).refused == {0: "row_missing"}
    assert spin_run([value(), value()], rows, given).refused == {1: "overlapping_orders"}
    again = {"known_at": datetime(2026, 10, 1, tzinfo=UTC), "known_at_basis": "load_time"}
    assert spin_run(value(), rows, [spin(**again)]).refused == {0: "row_already_repaired"}
    assert spin_run(value(again=True), rows, [spin(**again)]).refused == {}


@pytest.mark.parametrize(
    "o",
    [
        value(action_seq=None),
        value(day=None),
        value(factor=2.0),
        value(shares_per_old=None),
        value(shares_per_old=0),
        value(shares_per_old=True),
        value(spun_off={**SPUN, "instrument_id": ""}),
        value(spun_off={**SPUN, "source_symbol": "S1"}),
        value(spun_off="N1"),
        value(spun_off={**SPUN, "instrument_id": ONE}),
        value(action_type="cash_dividend_regular"),
        value(shares_per_old=10**400),
        typed(10**400),
        {**typed(7.0), "evidence": "  "},
        {**typed(7.0), "evidence": 3},
        value(amount=7.0, evidence="read"),
        typed(-1.0),
        typed("7"),
        typed(float("nan")),
        {**typed(7.0), "evidence": None},
        {k: v for k, v in typed(7.0).items() if k != "amount"},
        {**order(kind="cash", day=DAY, action_type="cash_dividend_regular"), "amount": 7.0},
        {**order(kind="spin", day=DAY), "shares_per_old": 0.5},
    ],
)
def test_spin_off_orders_that_say_too_little_or_too_much(o):
    assert spin_run(o, parted(7.0), [spin()]).refused == {0: "malformed_order"}


def ohlc(extremes, closes=1.0, opens=True):
    """A wrong stretch where only a share of the true highs, lows (and closes) is in cents."""
    rows = []
    for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True)):
        off = 0.005 if i % 10 >= extremes * 10 else 0.0
        row = {"open": c, "high": c + 1 + off, "low": c - 1 - off,
               "close": c + (0.005 if i % 10 >= closes * 10 else 0.0)}  # fmt: skip
        if not opens:
            row["open"] = None
        if LO <= i < HI:
            row = {k: v if v is None else round(v / F, 7) for k, v in row.items()}
        rows.append(price(d, row.pop("close"), **row))
    return rows


def test_highs_and_lows_may_hold_trades_below_the_cent():
    out = run(span(), ohlc(0.6))
    assert out.refused == {}
    assert out.evidence[0]["shares"]["high"]["after"] == 0.6
    assert out.evidence[0]["not_rounded"] == 40
    assert code(span(), ohlc(0.4)) == "scale_not_shown"
    assert code(span(), ohlc(0.6, closes=0.8)) == "scale_not_shown"
    assert code(span(), ohlc(0.6, opens=False)) == "scale_not_shown"
    assert code(span(fields=["high", "low", "close"]), ohlc(0.6)) == "scale_not_shown"
    few = [{**r, "open": None} if LO + 20 <= i < HI else r for i, r in enumerate(ohlc(0.6))]
    assert code(span(evidence="read"), few) == "scale_not_shown"  # 20 opens say too little


def test_an_amount_is_rounded_to_what_a_person_would_write():
    o = order(kind="cash", day=DAY, factor=3.0, action_type="cash_dividend_regular")
    assert run(o, acts=[cash(0.1)]).lines[0].new_value == 0.3  # not 0.30000000000000004


def test_actions_that_are_refused():
    two = [cash(), cash(0.1, seq=1)]
    o = order(kind="cash", day=DAY, factor=2.0, action_type="cash_dividend_regular")
    assert code(o, acts=two) == "several_actions"
    assert run({**o, "action_seq": 1}, acts=two).lines[0].new_value == 0.2
    assert code(o) == "row_missing"
    assert code({**o, "action_type": "spin_off"}, acts=two) == "malformed_order"
    assert code({k: v for k, v in o.items() if k != "action_type"}, acts=two) == "malformed_order"
    late = [cash(0.8, known_at=AS_OF + timedelta(days=1))]
    assert code(o, acts=late) == "changed_since_scan"


def test_a_missing_split():
    o = order(kind="split", day=DAY, factor=1.5, reviewed_days=[DAY])
    assert [(x.change, x.field, x.new_value) for x in run(o).lines] == [
        ("add", "ratio_old", 1.0),
        ("add", "ratio_new", 1.5),
    ]
    there = [action(DAYS[20], "split", ratio_old=1.0, ratio_new=2.0, action_seq=3)]
    assert code(o, acts=there) == "row_exists"


def test_a_split_must_show_in_the_closes():
    day = DAYS[LO]
    o = order(kind="split", day=day.isoformat(), factor=2.0)
    fell = [price(d, c if i < LO else round(c / 2, 2)) for i, (d, c) in
            enumerate(zip(DAYS, TRUE, strict=True))]  # fmt: skip
    assert run(o, fell).refused == {}
    assert code({**o, "factor": 0.5}, fell) == "split_not_shown"
    assert code({**o, "day": DAYS[LO + 1].isoformat()}, fell) == "split_not_shown"
    assert code({**o, "day": "2004-03-14"}, fell) == "split_not_shown"  # a Sunday
    assert code({**o, "day": DAYS[0].isoformat()}, fell) == "split_not_shown"  # nothing before
    assert code(o, stored(1.0)) == "split_not_shown"
    assert run({**o, "reviewed_days": [day.isoformat()]}, stored(1.0)).refused == {}


def test_an_as_of_to_come_is_refused():
    late = (datetime.now(UTC) + timedelta(days=2)).isoformat()
    assert code(span(as_of=late)) == "malformed_order"


def test_a_repaired_row_is_not_repaired_again_by_a_later_scan():
    """``as_of`` is typed by hand: what a repair wrote says so itself."""
    scan = datetime(2026, 12, 20, tzinfo=UTC).isoformat()
    again = {"known_at": datetime(2026, 12, 1, tzinfo=UTC), "known_at_basis": "load_time"}
    o = order(kind="cash", day=DAY, factor=2.0, action_type="cash_dividend_regular", as_of=scan)
    assert code(o, acts=[cash(0.8, **again)]) == "row_already_repaired"
    assert run({**o, "again": True}, acts=[cash(0.8, **again)]).lines[0].new_value == 1.6
    rows = [{**r, **again} for r in stored(8.0, 0, 200)]
    o = order(to=DAYS[-1].isoformat(), factor=8.0, evidence="read by hand", as_of=scan)
    assert code(o, rows) == "row_already_repaired"


def test_the_same_action_twice_in_a_file():
    o = order(kind="cash", day=DAY, factor=2.0, action_type="cash_dividend_regular")
    assert run([o, o], acts=[cash()]).refused == {1: "overlapping_orders"}


@pytest.mark.parametrize("key", ["except_", "reviewed_days"])
def test_a_day_the_series_does_not_hold(key):
    assert code(span(**{key: ["2004-03-14"]})) == "day_not_stored"


def test_a_dividend_on_the_edge_day_explains_its_part():
    """The share loses a third in cash the day the wrong scale ends."""
    rows = [
        price(d, round(c / F, 4) if i < 100 else round(c * 2 / 3, 2))
        for i, (d, c) in enumerate(zip(DAYS, TRUE, strict=True))
    ]
    o = order(to=DAYS[99].isoformat())
    paid = action(DAYS[100], "cash_dividend_special", amount=round(TRUE[99] / 3, 2), currency="USD",
                  per_share_basis="old_share")  # fmt: skip
    assert code(o, rows) == "edge_not_closed"
    assert run(o, rows, [paid]).refused == {}


def test_a_series_that_belongs_to_another_company_those_days_does_not_count():
    ids = [mapped(), mapped(ONE, "S2", end=DAYS[10]), mapped(TWO, "S2", start=DAYS[10])]
    rows = stored() + [price(d, 12.34, "S2") for d in DAYS[60:64]]
    assert run(span(), rows, ids=ids).refused == {}


def test_one_table_per_file():
    out = run([span(), order(kind="split", day=DAY, factor=1.5, reviewed_days=[DAY])])
    assert out.refused == {1: "second_table"} and out.lines == []


def test_one_refused_order_leaves_no_line():
    assert run([span(), order(kind="drop", factor=None)]).lines == []
