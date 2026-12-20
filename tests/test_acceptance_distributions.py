"""compare_distributions: two sources' cash distributions and splits per ex-date (chantier 6)."""

from datetime import date

import pyarrow as pa
from open_data_store.market.returns import RESOLVED_ACTIONS_SCHEMA

from market_data.acceptance import (
    DISTRIBUTION_COMPARISON_SCHEMA,
    DISTRIBUTION_TOLERANCE,
    compare_distributions,
)

A = "mof:" + "a" * 32
D1, D2 = date(2024, 3, 1), date(2024, 6, 3)


def _acts(*rows, source="s"):
    out = []
    for i, (inst, d, kind, amount, *ratios) in enumerate(rows):
        old, new = ratios if ratios else (None, None)
        out.append(
            dict(
                instrument_id=inst,
                ex_date=d,
                action_type=kind,
                action_seq=i + 1,
                amount=amount,
                currency="USD",
                amount_basis="gross",
                per_share_basis=None,
                ratio_old=old,
                ratio_new=new,
                source_code=source,
            )
        )
    return pa.Table.from_pylist(out, schema=RESOLVED_ACTIONS_SCHEMA)  # fmt: skip


def _status(t):
    return {(r["ex_date"], r["kind"]): r["status"] for r in t.to_pylist()}


def test_tolerance_default():
    assert DISTRIBUTION_TOLERANCE == 0.005


def test_distributions_match_within_tolerance():
    a = _acts((A, D1, "cash_dividend_regular", 1.000))
    b = _acts((A, D1, "cash_dividend_regular", 1.004))
    got = compare_distributions(a, b)
    assert got.schema.equals(DISTRIBUTION_COMPARISON_SCHEMA)
    assert _status(got) == {(D1, "cash"): "match"}
    assert _status(compare_distributions(a, _acts((A, D1, "cash_dividend_regular", 1.01)))) == {
        (D1, "cash"): "amount_differs"
    }


def test_distribution_only_in_one_source():
    a = _acts((A, D1, "cash_dividend_regular", 1.0), (A, D2, "cash_dividend_regular", 1.0))
    b = _acts((A, D2, "cash_dividend_regular", 1.0))
    assert _status(compare_distributions(a, b)) == {(D1, "cash"): "only_a", (D2, "cash"): "match"}
    assert _status(compare_distributions(b, a))[(D1, "cash")] == "only_b"


def test_two_distributions_same_ex_date_are_summed():
    a = _acts((A, D1, "cash_dividend_regular", 0.30), (A, D1, "cash_dividend_special", 0.70))
    b = _acts((A, D1, "cash_dividend_regular", 1.00))
    assert _status(compare_distributions(a, b)) == {(D1, "cash"): "match"}


def test_splits_compared_by_ratio():
    a = _acts((A, D1, "split", None, 1.0, 2.0))
    assert _status(compare_distributions(a, _acts((A, D1, "split", None, 1.0, 2.0)))) == {
        (D1, "split"): "match"
    }
    assert _status(compare_distributions(a, _acts((A, D1, "split", None, 1.0, 3.0)))) == {
        (D1, "split"): "amount_differs"
    }
