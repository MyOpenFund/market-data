"""Index review calendar: rule-derived events, exceptions and verified dates.

An event falls on the third Friday of an era month: ``last_old_session`` is the last session on or
before that Friday and ``effective_date`` the first session after it, on the index's exchange
calendar. Exceptions (package data) replace the rule event they move; the verified file (package
data) marks the effective dates confirmed against public notices.
"""

from __future__ import annotations

import csv
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from importlib import resources

import pyarrow as pa

from market_data._calendars import calendar

DEFAULT_HORIZON_YEARS = 2
# Calendar margin around the requested range, so the Friday's neighbouring sessions exist.
SESSION_MARGIN = timedelta(days=31)
KNOWN_AT_BASIS = "load_time"
KNOWN_AT_KIND = "collected"
_DATA_DIR = ("data", "index_calendar")
# Fridays further than this outside the range cannot have an effective date inside it.
FRIDAY_MARGIN = timedelta(days=10)
_FRIDAY = 4


@dataclass(frozen=True)
class RuleEra:
    start: date
    review_months: tuple[int, ...]
    rebalance_months: tuple[int, ...]


@dataclass(frozen=True)
class IndexRule:
    index_code: str
    mic: str
    eras: tuple[RuleEra, ...]


_START = date(1990, 1, 1)
_QUARTERS = (3, 6, 9, 12)
RULES: Mapping[str, IndexRule] = {
    "SPX": IndexRule("SPX", "XNYS", (RuleEra(_START, _QUARTERS, ()),)),
    "NDX": IndexRule(
        "NDX",
        "XNYS",
        (RuleEra(_START, (12,), (3, 6, 9)), RuleEra(date(2026, 5, 1), _QUARTERS, ())),
    ),
    "SXXP": IndexRule("SXXP", "XLON", (RuleEra(_START, _QUARTERS, ()),)),
}


@dataclass(frozen=True)
class CalendarEvent:
    index_code: str
    event_type: str
    last_old_session: date
    effective_date: date
    status: str
    reference: str | None


def _read_csv(name: str) -> list[dict[str, str]]:
    text = resources.files("market_data").joinpath(*_DATA_DIR, name).read_text(encoding="utf-8")
    return list(csv.DictReader(text.splitlines()))


def load_verified() -> dict[tuple[str, date], str | None]:
    """Verified effective dates: ``(index_code, effective_date) -> reference``."""
    return {
        (r["index_code"], date.fromisoformat(r["effective_date"])): r["reference"] or None
        for r in _read_csv("verified_review_dates.csv")
    }


def load_exceptions() -> list[dict[str, str]]:
    """Exception rows; each moves one rule event (index code, event type, rule effective date)."""
    return _read_csv("exceptions.csv")


def third_friday(year: int, month: int) -> date:
    first = date(year, month, 1)
    return first + timedelta(days=(_FRIDAY - first.weekday()) % 7 + 14)


def _era_at(rule: IndexRule, day: date) -> RuleEra | None:
    current = None
    for era in sorted(rule.eras, key=lambda e: e.start):
        if era.start <= day:
            current = era
    return current


def events(
    index_code: str,
    start: date,
    end: date,
    *,
    today: date,
    verified: Mapping[tuple[str, date], str | None] | None = None,
    exceptions: Iterable[Mapping[str, str]] | None = None,
) -> list[CalendarEvent]:
    """Events of ``index_code`` whose effective date is in ``[start, end]``, in date order.

    ``verified`` and ``exceptions`` default to the package data."""
    if index_code not in RULES:
        raise ValueError(f"no calendar rule for index {index_code!r}; known: {sorted(RULES)}")
    rule = RULES[index_code]
    verified = load_verified() if verified is None else verified
    exceptions = load_exceptions() if exceptions is None else exceptions
    moved = {
        (r["event_type"], date.fromisoformat(r["rule_effective_date"])): r
        for r in exceptions
        if r["index_code"] == index_code
    }
    cal = calendar(rule.mic, start - SESSION_MARGIN, end + SESSION_MARGIN)
    import pandas as pd

    def session(day: date, direction: str) -> date:
        return cal.date_to_session(pd.Timestamp(day), direction=direction).date()

    out: list[CalendarEvent] = []
    for year in range(start.year - 1, end.year + 1):
        for month in range(1, 13):
            friday = third_friday(year, month)
            if not start - FRIDAY_MARGIN <= friday <= end + FRIDAY_MARGIN:
                continue
            era = _era_at(rule, friday)
            if era is None:
                continue
            if month in era.review_months:
                kind = "review"
            elif month in era.rebalance_months:
                kind = "rebalance"
            else:
                continue
            last_old = session(friday, "previous")
            effective = session(friday + timedelta(days=1), "next")
            reference = None
            exc = moved.get((kind, effective))
            if exc is not None:
                last_old = date.fromisoformat(exc["last_old_session"])
                effective = date.fromisoformat(exc["effective_date"])
                reference = exc["reference"] or None
            if not start <= effective <= end:
                continue
            if (index_code, effective) in verified:
                status = "verified"
                reference = verified[(index_code, effective)] or reference
            elif effective > today:
                status = "projected"
            else:
                status = "rule"
            out.append(CalendarEvent(index_code, kind, last_old, effective, status, reference))
    return sorted(out, key=lambda e: (e.effective_date, e.event_type))


def calendar_table(
    *,
    source_code: str,
    start: date,
    end_year: int,
    load_time: datetime,
    previous: pa.Table | None = None,
    verified: Mapping[tuple[str, date], str | None] | None = None,
    exceptions: Iterable[Mapping[str, str]] | None = None,
) -> pa.Table:
    """Every ruled index over ``[start, 31 Dec end_year]`` as an INDEX_CALENDAR table.

    ``previous`` is the published calendar: every active row of ``source_code`` whose key
    (index, event type, effective date) is absent from the new output gets a retirement row
    (``is_active`` false)."""
    from open_data_store.contracts.standard.market import INDEX_CALENDAR

    if load_time.tzinfo is None:
        raise ValueError("load_time must be timezone-aware")
    today = load_time.astimezone(UTC).date()
    end = date(end_year, 12, 31)
    verified = load_verified() if verified is None else verified
    exceptions = load_exceptions() if exceptions is None else list(exceptions)
    rows: list[dict] = []
    keys: set[tuple[str, str, date]] = set()
    for code in RULES:
        for ev in events(code, start, end, today=today, verified=verified, exceptions=exceptions):
            keys.add((code, ev.event_type, ev.effective_date))
            rows.append(
                {
                    "index_code": code,
                    "event_type": ev.event_type,
                    "last_old_session": ev.last_old_session,
                    "announce_date": None,
                    "status": ev.status,
                    "reference": ev.reference,
                    "is_active": True,
                    "valid_date": ev.effective_date,
                }
            )
    if previous is not None and previous.num_rows:
        latest: dict[tuple[str, str, date], dict] = {}
        for row in sorted(previous.to_pylist(), key=lambda r: r["known_at"]):
            if row["source_code"] != source_code:
                continue
            latest[(row["index_code"], row["event_type"], row["valid_date"])] = row
        for key, row in latest.items():
            if row["is_active"] and key not in keys:
                rows.append(
                    {
                        **{c: row[c] for c in ("index_code", "event_type", "last_old_session")},
                        "announce_date": row["announce_date"],
                        "status": row["status"],
                        "reference": row["reference"],
                        "is_active": False,
                        "valid_date": row["valid_date"],
                    }
                )
    for row in rows:
        row.update(
            known_at=load_time,
            known_at_kind=KNOWN_AT_KIND,
            known_at_basis=KNOWN_AT_BASIS,
            source_code=source_code,
            source_doc_id=None,
        )
    return pa.Table.from_pylist(rows, schema=INDEX_CALENDAR.schema)
