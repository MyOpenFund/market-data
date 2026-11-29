from datetime import UTC, date, datetime

import pyarrow as pa
import pytest
from open_data_store.contracts.standard.market import INDEX_CALENDAR

from market_data import index_calendar as ic

TODAY = date(2026, 11, 29)
NO_EXC: list = []
NO_VER: dict = {}


def test_spx_march_2020():
    (ev,) = ic.events(
        "SPX", date(2020, 3, 1), date(2020, 3, 31), today=TODAY, verified=NO_VER, exceptions=NO_EXC
    )
    assert (ev.event_type, ev.last_old_session, ev.effective_date) == (
        "review",
        date(2020, 3, 20),
        date(2020, 3, 23),
    )


def test_good_friday_2008():
    (ev,) = ic.events(
        "SPX", date(2008, 3, 1), date(2008, 3, 31), today=TODAY, verified=NO_VER, exceptions=NO_EXC
    )
    assert (ev.last_old_session, ev.effective_date) == (date(2008, 3, 20), date(2008, 3, 24))


def test_ndx_eras():
    evs = ic.events(
        "NDX", date(2025, 1, 1), date(2025, 12, 31), today=TODAY, verified=NO_VER, exceptions=NO_EXC
    )
    assert [(e.effective_date.month, e.event_type) for e in evs] == [
        (3, "rebalance"),
        (6, "rebalance"),
        (9, "rebalance"),
        (12, "review"),
    ]
    (june,) = ic.events(
        "NDX", date(2026, 6, 1), date(2026, 6, 30), today=TODAY, verified=NO_VER, exceptions=NO_EXC
    )
    assert june.event_type == "review"


def test_sxxp_uses_xlon():
    (ev,) = ic.events(
        "SXXP",
        date(2024, 12, 1),
        date(2024, 12, 31),
        today=TODAY,
        verified=NO_VER,
        exceptions=NO_EXC,
    )
    assert ev.effective_date == date(2024, 12, 23)


def test_status_verified_rule_projected():
    verified = {("SPX", date(2020, 3, 23)): "ref"}
    kw = dict(today=TODAY, verified=verified, exceptions=NO_EXC)
    (a,) = ic.events("SPX", date(2020, 3, 1), date(2020, 3, 31), **kw)
    (b,) = ic.events("SPX", date(2020, 6, 1), date(2020, 6, 30), **kw)
    (c,) = ic.events("SPX", date(2027, 3, 1), date(2027, 3, 31), **kw)
    assert (a.status, a.reference) == ("verified", "ref")
    assert (b.status, b.reference) == ("rule", None)
    assert c.status == "projected"


def test_exception_replaces_rule():
    exc = [
        {
            "index_code": "SPX",
            "event_type": "review",
            "rule_effective_date": "2020-03-23",
            "last_old_session": "2020-03-26",
            "effective_date": "2020-03-27",
            "reference": "note",
        }
    ]
    (ev,) = ic.events(
        "SPX", date(2020, 3, 1), date(2020, 3, 31), today=TODAY, verified=NO_VER, exceptions=exc
    )
    assert (ev.last_old_session, ev.effective_date, ev.reference) == (
        date(2020, 3, 26),
        date(2020, 3, 27),
        "note",
    )


LOAD = datetime(2026, 11, 29, 12, tzinfo=UTC)


def _table(**kw):
    kw.setdefault("verified", NO_VER)
    kw.setdefault("exceptions", NO_EXC)
    return ic.calendar_table(
        source_code="cal", start=date(2020, 1, 1), end_year=2020, load_time=LOAD, **kw
    )


def test_calendar_table_follows_contract():
    t = _table()
    assert t.schema.equals(INDEX_CALENDAR.schema)
    assert set(t["known_at_basis"].to_pylist()) == {"load_time"}
    assert set(t["is_active"].to_pylist()) == {True}
    assert set(t["index_code"].to_pylist()) == set(ic.RULES)


def test_moved_event_emits_retirement_row():
    first = _table()
    exc = [
        {
            "index_code": "SPX",
            "event_type": "review",
            "rule_effective_date": "2020-03-23",
            "last_old_session": "2020-03-26",
            "effective_date": "2020-03-27",
            "reference": "",
        }
    ]
    second = _table(previous=first, exceptions=exc)
    rows = [
        r for r in second.to_pylist() if r["index_code"] == "SPX" and r["valid_date"].month == 3
    ]
    by_date = {r["valid_date"]: r["is_active"] for r in rows}
    assert by_date == {date(2020, 3, 23): False, date(2020, 3, 27): True}
    assert pa.concat_tables([first, second]).num_rows > first.num_rows


def test_package_data_consistent():
    verified = ic.load_verified()
    counts = {}
    for code, _ in verified:
        counts[code] = counts.get(code, 0) + 1
    assert counts == {"SPX": 43, "NDX": 29, "SXXP": 24}
    exceptions = ic.load_exceptions()
    for code in ic.RULES:
        dates = {
            e.effective_date
            for e in ic.events(
                code,
                date(1990, 1, 1),
                date(2030, 12, 31),
                today=TODAY,
                verified=verified,
                exceptions=exceptions,
            )
        }
        missing = [eff for c, eff in verified if c == code and eff not in dates]
        assert not missing, (code, missing)


def test_unknown_index_refused():
    with pytest.raises(ValueError, match="no calendar rule"):
        ic.events("ZZZ", date(2020, 1, 1), date(2020, 12, 31), today=TODAY)
