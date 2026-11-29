from datetime import UTC, date, datetime, timedelta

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


def _previous_row(index_code, valid_date, *, source_code="cal", active=True, last_old=None):
    return {
        "index_code": index_code,
        "event_type": "review",
        "last_old_session": last_old or valid_date - timedelta(days=3),
        "announce_date": None,
        "status": "rule",
        "reference": None,
        "is_active": active,
        "valid_date": valid_date,
        "known_at": datetime(2026, 1, 1, tzinfo=UTC),
        "known_at_kind": "collected",
        "known_at_basis": "load_time",
        "source_code": source_code,
        "source_doc_id": None,
    }


def _retired(table):
    return sorted(
        (r["index_code"], r["valid_date"]) for r in table.to_pylist() if not r["is_active"]
    )


def test_retirement_scoped_to_range_indices_and_source():
    previous = pa.Table.from_pylist(
        [
            _previous_row("SPX", date(2020, 3, 25)),  # in scope, key gone: retired
            _previous_row("SPX", date(2019, 3, 18)),  # before start: kept
            _previous_row("SPX", date(2021, 3, 22)),  # after 31 Dec end_year: kept
            _previous_row("NDX", date(2020, 3, 25)),  # another index of the run: retired
            _previous_row("SXXP", date(2020, 3, 25)),  # an index not in this run: kept
            _previous_row("SPX", date(2020, 4, 1), source_code="other"),  # other source: kept
            _previous_row("SPX", date(2020, 5, 1), active=False),  # already retired: kept
        ],
        schema=INDEX_CALENDAR.schema,
    )
    table = _table(previous=previous, indices=["SPX", "NDX"])
    assert set(table["index_code"].to_pylist()) == {"SPX", "NDX"}
    assert _retired(table) == [("NDX", date(2020, 3, 25)), ("SPX", date(2020, 3, 25))]
    (row,) = [r for r in table.to_pylist() if not r["is_active"] and r["index_code"] == "SPX"]
    assert row["known_at"] == LOAD and row["source_code"] == "cal"
    assert row["last_old_session"] == date(2020, 3, 22)


def test_shorter_horizon_does_not_retire_later_projections():
    first = ic.calendar_table(
        source_code="cal", start=date(2026, 1, 1), end_year=2028, load_time=LOAD,
        verified=NO_VER, exceptions=NO_EXC,
    )  # fmt: skip
    second = ic.calendar_table(
        source_code="cal", start=date(2026, 1, 1), end_year=2026, load_time=LOAD,
        previous=first, verified=NO_VER, exceptions=NO_EXC,
    )  # fmt: skip
    assert _retired(second) == []
    assert max(second["valid_date"].to_pylist()).year == 2026


def test_retirement_reads_the_latest_row_per_key():
    old = _previous_row("SPX", date(2020, 3, 25))
    newer = old | {"is_active": False, "known_at": datetime(2026, 2, 1, tzinfo=UTC)}
    previous = pa.Table.from_pylist([newer, old], schema=INDEX_CALENDAR.schema)
    assert _retired(_table(previous=previous, indices=["SPX"])) == []


def test_unknown_index_in_calendar_table_refused():
    with pytest.raises(ValueError, match="no calendar rule"):
        _table(indices=["ZZZ"])


EXC_ROW = {
    "index_code": "SPX",
    "event_type": "review",
    "rule_effective_date": "2020-03-23",
    "last_old_session": "2020-03-26",
    "effective_date": "2020-03-27",
    "reference": "",
}


def test_package_exceptions_are_valid_and_each_moves_a_rule_event():
    ic.validate_exceptions()
    for row in ic.load_exceptions():
        rule = date.fromisoformat(row["rule_effective_date"])
        moved = date.fromisoformat(row["effective_date"])
        evs = ic.events(
            row["index_code"], rule, rule, today=TODAY, verified=NO_VER, exceptions=NO_EXC
        )
        assert [(e.event_type, e.effective_date) for e in evs] == [(row["event_type"], rule)]
        (got,) = [
            e
            for e in ic.events(
                row["index_code"], min(rule, moved), max(rule, moved), today=TODAY,
                verified=NO_VER, exceptions=[row],
            )
            if e.event_type == row["event_type"]
        ]  # fmt: skip
        assert got.effective_date == moved
        assert got.last_old_session == date.fromisoformat(row["last_old_session"])


@pytest.mark.parametrize(
    ("change", "match"),
    [
        ({"rule_effective_date": "2020-03-24"}, "match no rule event"),  # not a rule date
        ({"event_type": "rebalance"}, "match no rule event"),  # SPX has no rebalance
        ({"event_type": "reshuffle"}, "event_type"),
        ({"index_code": "ZZZ"}, "index_code"),
        ({"effective_date": "2020-13-01"}, "bad or missing date"),
        ({"last_old_session": ""}, "bad or missing date"),
        ({"last_old_session": "2020-03-27"}, "before effective_date"),
    ],
)
def test_bad_exception_rows_raise(change, match):
    row = EXC_ROW | change
    with pytest.raises(ValueError, match=match):
        ic.validate_exceptions([row])
    if row["index_code"] in ic.RULES:
        with pytest.raises(ValueError, match=match):
            ic.events(
                "SPX", date(2020, 1, 1), date(2020, 12, 31), today=TODAY,
                verified=NO_VER, exceptions=[row],
            )  # fmt: skip


def test_exception_row_outside_the_range_is_not_checked_for_consumption():
    row = EXC_ROW | {"rule_effective_date": "2020-03-24"}
    evs = ic.events(
        "SPX", date(2021, 1, 1), date(2021, 12, 31), today=TODAY, verified=NO_VER, exceptions=[row]
    )
    assert len(evs) == 4
