from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from market_data.daily.sessions import CatchupTooLargeError, last_priced_session, sessions_to_do

DELAY = timedelta(minutes=120)


def paris(y, m, d, hh, mm):
    return datetime(y, m, d, hh, mm, tzinfo=ZoneInfo("Europe/Paris"))


def test_skipped_night_catches_up():
    # Last priced Mon 26 Oct 2026; Thursday 06:30 Paris: Thursday itself has not closed.
    out = sessions_to_do(
        date(2026, 10, 26),
        paris(2026, 10, 29, 6, 30),
        mic="XNYS",
        publication_delay=DELAY,
        max_catchup=20,
    )
    assert out == [date(2026, 10, 27), date(2026, 10, 28)]


def test_holiday_skipped():
    # Thanksgiving 2026-11-26 is not a session.
    out = sessions_to_do(
        date(2026, 11, 23),
        datetime(2026, 11, 30, 5, 30, tzinfo=UTC),
        mic="XNYS",
        publication_delay=DELAY,
        max_catchup=20,
    )
    assert out == [date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 27)]


def test_publication_delay():
    close = datetime(2026, 10, 27, 20, 0, tzinfo=UTC)  # EDT close 16:00
    kw = {"mic": "XNYS", "publication_delay": timedelta(hours=2), "max_catchup": 20}
    last = date(2026, 10, 26)
    assert sessions_to_do(last, close + timedelta(hours=1), **kw) == []
    assert sessions_to_do(last, close + timedelta(hours=2), **kw) == [date(2026, 10, 27)]


def test_nothing_to_do_when_up_to_date():
    out = sessions_to_do(
        date(2026, 10, 28),
        datetime(2026, 10, 29, 5, 30, tzinfo=UTC),
        mic="XNYS",
        publication_delay=DELAY,
        max_catchup=20,
    )
    assert out == []


def test_too_many_raises():
    kw = {"mic": "XNYS", "publication_delay": DELAY, "max_catchup": 20}
    now = datetime(2026, 10, 31, 12, 0, tzinfo=UTC)  # 21 sessions: 2 to 30 Oct
    with pytest.raises(CatchupTooLargeError) as e:
        sessions_to_do(date(2026, 10, 1), now, **kw)
    assert e.value.count == 21
    assert isinstance(e.value, ValueError)
    assert "21" in str(e.value) and "manual" in str(e.value)
    # exactly at the bound is fine
    assert len(sessions_to_do(date(2026, 10, 1), now, **{**kw, "max_catchup": 21})) == 21


def test_naive_now_rejected():
    with pytest.raises(ValueError, match="timezone"):
        sessions_to_do(
            date(2026, 10, 26),
            datetime(2026, 10, 29, 5, 30),
            mic="XNYS",
            publication_delay=DELAY,
            max_catchup=20,
        )


def test_last_priced_ignores_other_sources(make_prices):
    prices = make_prices(
        [
            ("my_export", date(2026, 10, 26)),
            ("massive", date(2026, 10, 27)),
            ("tiingo", date(2026, 10, 29)),
        ]
    )
    assert last_priced_session(prices, ["massive", "my_export"]) == date(2026, 10, 27)


def test_last_priced_none_without_rows(make_prices):
    prices = make_prices([("tiingo", date(2026, 10, 29))])
    assert last_priced_session(prices, ["massive"]) is None
    assert last_priced_session(make_prices([]), ["massive"]) is None
