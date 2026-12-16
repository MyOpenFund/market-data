"""The default schedule against the default publication delay, over two whole years.

The image runs ``30 4 * * 2-6`` in Europe/Paris (04:30, Tuesday to Saturday) and the job treats a
session as published ``MOF_DAILY_PUBLICATION_DELAY_MIN`` minutes after its close. Since the 23/5
extended hours Massive's free plan serves the session of the day by about 20:20 ET (probe
2026-12-11; HTTP 403 before). With the 360-minute default a 16:00 ET close is due at 22:00 ET,
and 04:30 Paris is 22:30 ET, or 23:30 ET in the weeks when the US and the EU are not on summer
time together.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from open_data_store.market.asof import sessions

from market_data.daily.config import DailyConfig
from market_data.daily.sessions import sessions_to_do

PARIS = ZoneInfo("Europe/Paris")
NEW_YORK = ZoneInfo("America/New_York")
ROOT = Path(__file__).resolve().parents[2]
FIRST, LAST = date(2026, 1, 1), date(2027, 12, 31)
LATEST_PUBLICATION_SEEN = (20, 20)  # ET, probe 2026-12-11 (23/5 extended hours)


def _fires(first: date, last: date) -> list[datetime]:
    """Every ``30 4 * * 2-6`` fire in Europe/Paris between ``first`` and ``last``."""
    out, day = [], first
    while day <= last:
        if day.isoweekday() in (2, 3, 4, 5, 6):
            out.append(datetime(day.year, day.month, day.day, 4, 30, tzinfo=PARIS))
        day += timedelta(days=1)
    return out


def _calendar(first: date, last: date) -> dict[date, datetime]:
    cal = sessions("XNYS", first, last)
    return dict(zip(cal["session_date"].to_pylist(), cal["close_utc"].to_pylist(), strict=True))


def test_image_default_cron_is_the_simulated_one() -> None:
    assert 'DAILY_CRON="30 4 * * 2-6"' in (ROOT / "Dockerfile").read_text()
    assert "Europe/Paris" in (ROOT / "Dockerfile").read_text()


def test_default_delay_is_six_hours() -> None:
    assert DailyConfig.from_env({}).publication_delay == timedelta(minutes=360)


def test_a_1600_et_close_is_due_at_2200_et() -> None:
    delay = DailyConfig.from_env({}).publication_delay
    session = date(2026, 12, 9)  # a full day, close 16:00 ET
    assert _calendar(session, session)[session] == datetime(2026, 12, 9, 16, 0, tzinfo=NEW_YORK)
    before = datetime(2026, 12, 9, 21, 59, tzinfo=NEW_YORK)
    at = datetime(2026, 12, 9, 22, 0, tzinfo=NEW_YORK)
    last = date(2026, 12, 8)
    assert sessions_to_do(last, before, publication_delay=delay, max_catchup=20) == []
    assert sessions_to_do(last, at, publication_delay=delay, max_catchup=20) == [session]


def test_every_session_is_taken_the_night_it_closes_over_two_years() -> None:
    """Each run takes exactly the session of its own New York evening: none skipped, none one
    night late, none due before its close + delay; the DST gap weeks are included."""
    delay = DailyConfig.from_env({}).publication_delay
    calendar = _calendar(FIRST - timedelta(days=10), LAST)
    fires = _fires(FIRST, LAST)
    last = max(d for d in calendar if d < fires[0].astimezone(NEW_YORK).date())
    taken: list[date] = []
    gap_fires = 0
    for fire in fires:
        et = fire.astimezone(NEW_YORK)
        assert (et.hour, et.minute) in ((22, 30), (23, 30)), fire
        gap_fires += et.hour == 23
        out = sessions_to_do(last, fire, publication_delay=delay, max_catchup=20)
        expected = [et.date()] if et.date() in calendar else []
        assert out == expected, (fire, out)
        for day in out:
            close = calendar[day]
            assert close + delay <= fire  # never due early
            published = close.astimezone(NEW_YORK).replace(
                hour=LATEST_PUBLICATION_SEEN[0], minute=LATEST_PUBLICATION_SEEN[1]
            )
            assert published < fire, (fire, day)  # asked after the latest publication seen
        taken += out
        last = taken[-1] if taken else last
    first_et, last_et = fires[0].astimezone(NEW_YORK).date(), fires[-1].astimezone(NEW_YORK).date()
    assert taken == sorted(d for d in calendar if first_et <= d <= last_et)
    assert len(taken) == len(set(taken))
    # 2026: 20 fires at 23:30 ET, 2027: 15 (US switches before the EU in March, after in autumn)
    assert gap_fires == 35


@pytest.mark.parametrize(
    ("fire", "session"),
    [
        # March 2026: US on summer time from Sun 8 Mar, the EU from Sun 29 Mar
        (datetime(2026, 3, 10, 4, 30, tzinfo=PARIS), date(2026, 3, 9)),
        (datetime(2026, 3, 28, 4, 30, tzinfo=PARIS), date(2026, 3, 27)),
        # autumn 2026: the EU back on winter time Sun 25 Oct, the US Sun 1 Nov
        (datetime(2026, 10, 27, 4, 30, tzinfo=PARIS), date(2026, 10, 26)),
        (datetime(2026, 10, 31, 4, 30, tzinfo=PARIS), date(2026, 10, 30)),
        # the same gaps in 2027 (US 14 Mar / EU 28 Mar; EU 31 Oct / US 7 Nov)
        (datetime(2027, 3, 16, 4, 30, tzinfo=PARIS), date(2027, 3, 15)),
        (datetime(2027, 11, 6, 4, 30, tzinfo=PARIS), date(2027, 11, 5)),
    ],
)
def test_dst_gap_weeks(fire: datetime, session: date) -> None:
    delay = DailyConfig.from_env({}).publication_delay
    assert fire.astimezone(NEW_YORK).hour == 23
    last = max(d for d in _calendar(session - timedelta(days=10), session) if d < session)
    assert sessions_to_do(last, fire, publication_delay=delay, max_catchup=20) == [session]


def test_half_day_close_is_due_at_1900_et() -> None:
    delay = DailyConfig.from_env({}).publication_delay
    session = date(2026, 11, 27)  # day after Thanksgiving, close 13:00 ET
    assert _calendar(session, session)[session].astimezone(NEW_YORK).hour == 13
    at = datetime(2026, 11, 27, 19, 0, tzinfo=NEW_YORK)
    assert sessions_to_do(date(2026, 11, 25), at, publication_delay=delay, max_catchup=20) == [
        session
    ]
