from datetime import date

import pytest

from market_data.repair.grid import GridRules, is_whole, may_be_right, shares, snap

R = GridRules()
OLD, MIDDLE, NEW = date(1998, 5, 5), date(2000, 12, 5), date(2004, 5, 5)


@pytest.mark.parametrize(
    "price, day, want",
    [
        (10.0156, OLD, 10 + 1 / 64),
        (10.0156, NEW, None),
        (10.0101, NEW, 10.01),
        (10.005, NEW, None),
        (10.01, OLD, None),
        (10.5, MIDDLE, None),  # both grids at once: silent
        (0.5, NEW, None),  # four decimals allowed: silent
        (1.0, NEW, 1.0),
    ],
)
def test_snap(price, day, want):
    assert snap(price, day, R) == want


def test_the_days_the_grid_changes():
    assert R.step(date(2000, 8, 27)) == 1 / 64 and R.step(date(2000, 8, 28)) is None
    assert R.step(date(2001, 4, 9)) is None and R.step(date(2001, 4, 10)) == 0.01


def test_only_closes_that_can_be_judged_count():
    pairs = [(NEW, 10.005, 20.01), (NEW, 10.0, 20.005), (MIDDLE, 10.0, 20.0), (NEW, 0.5, 2.0)]
    s = shares(pairs, R)
    assert (s.informative, s.before, s.after) == (2, 0.5, 0.5)
    assert shares([], R).informative == 0


def test_may_be_right():
    assert may_be_right(10.0, NEW, R, "USD") and not may_be_right(10.005, NEW, R, "USD")
    for silent in ((10.005, NEW, R, "EUR"), (10.005, MIDDLE, R, "USD"), (0.505, NEW, R, "USD")):
        assert may_be_right(*silent)


@pytest.mark.parametrize("f, want", [(8.0, True), (1 / 15, True), (0.06666667, True), (1.5, False),
                                     (1.00462, False), (4.3203549, False),
                                     (2.001, False)])  # fmt: skip
def test_whole_factors(f, want):
    assert is_whole(f, R) is want
