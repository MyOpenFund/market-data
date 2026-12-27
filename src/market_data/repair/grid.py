"""The price grid of US shares: a close multiplied by something leaves it. Evidence for a scale.

Blind to a factor n or 1/n, and to closes under 1 (four decimals are allowed there)."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class GridRules:
    """Every threshold of the evidence asked from a scale (``draft``)."""

    decimals_begin: date = date(2000, 8, 28)  # first shares quoted in cents
    decimals_done: date = date(2001, 4, 10)  # all of them; between the two, a close says nothing
    fraction: float = 1 / 64
    cent: float = 0.01
    tolerance: float = 0.12  # of a step
    min_price: float = 1.0
    currency: str = "USD"
    max_on_before: float = 0.5
    min_on_after: float = 0.9
    min_on_after_extremes: float = 0.5  # highs and lows, when opens and closes are on the grid
    min_informative: int = 30
    whole_tolerance: float = 1e-4
    min_edge_log: float = 0.05
    max_edge_left: float = 0.25  # log move a repaired edge may keep
    max_first_close_days: int = 7  # from the ex-date to the first close of a share spun off
    decimals: int = 10  # of what the grid does not round

    def step(self, day: date) -> float | None:
        if day < self.decimals_begin:
            return self.fraction
        return self.cent if day >= self.decimals_done else None


def snap(price: float, day: date, rules: GridRules) -> float | None:
    """The grid price ``price`` stands for; None when off the grid or when the grid is silent."""
    step = rules.step(day)
    if step is None or price < rules.min_price:
        return None
    units = price / step
    if abs(units - round(units)) > rules.tolerance:
        return None
    return round(units) / 64 if step == rules.fraction else round(price, 2)


@dataclass(frozen=True)
class Shares:
    """How many closes can be judged, and the share of them on the grid before and after."""

    informative: int
    before: float
    after: float


def shares(pairs: Iterable[tuple[date, float, float]], rules: GridRules) -> Shares:
    """``pairs``: (day, stored price, multiplied price)."""
    judged = [
        (snap(old, day, rules) is not None, snap(new, day, rules) is not None)
        for day, old, new in pairs
        if rules.step(day) is not None and min(old, new) >= rules.min_price
    ]
    n = len(judged)
    if not n:
        return Shares(0, 0.0, 0.0)
    return Shares(n, sum(b for b, _ in judged) / n, sum(a for _, a in judged) / n)


def may_be_right(price: float, day: date, rules: GridRules, currency: str) -> bool:
    """On the grid as stored, or nothing to judge it by: the day may not need the repair."""
    if currency != rules.currency or rules.step(day) is None or price < rules.min_price:
        return True
    return snap(price, day, rules) is not None


def was_right(old: float, new: float, day: date, rules: GridRules, currency: str) -> bool:
    """On the grid as stored and off it once multiplied, both judged."""
    return (
        currency == rules.currency
        and rules.step(day) is not None
        and min(old, new) >= rules.min_price
        and snap(old, day, rules) is not None
        and snap(new, day, rules) is None
    )


def is_whole(factor: float, rules: GridRules) -> bool:
    """n or 1/n, n from 2: the grid cannot confirm such a factor."""
    for x in (factor, 1 / factor):
        n = round(x)
        if n >= 2 and abs(x / n - 1) <= rules.whole_tolerance:
            return True
    return False
