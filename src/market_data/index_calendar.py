"""Index review calendar: rule-derived events, exceptions and verified dates.

An event falls on the third Friday of an era month: ``last_old_session`` is the last session on or
before that Friday and ``effective_date`` the first session after it, on the index's exchange
calendar. Exceptions (package data) replace the rule event they move; the verified file (package
data) marks the effective dates confirmed against public notices.
"""

from __future__ import annotations

import csv
from collections.abc import Callable, Iterable, Mapping, Sequence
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


EVENT_TYPES = ("review", "rebalance")


def _check_exception(row: Mapping[str, str]) -> tuple[str, date]:
    """``(event_type, rule_effective_date)`` of a valid exception row; a bad row raises."""
    what = f"exception row {dict(row)!r}"
    if row.get("index_code") not in RULES:
        raise ValueError(f"{what}: unknown index_code; known: {sorted(RULES)}")
    if row.get("event_type") not in EVENT_TYPES:
        raise ValueError(f"{what}: unknown event_type; expected one of {EVENT_TYPES}")
    try:
        rule, last_old, effective = (
            date.fromisoformat(row[c])
            for c in ("rule_effective_date", "last_old_session", "effective_date")
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError(f"{what}: bad or missing date") from exc
    if not last_old < effective:
        raise ValueError(f"{what}: last_old_session must be before effective_date")
    return row["event_type"], rule


def validate_exceptions(exceptions: Iterable[Mapping[str, str]] | None = None) -> None:
    """Every exception row (default: the package data) is valid and moves a generated rule
    event: an unknown index or event type, a bad date, ``last_old_session >= effective_date``
    or a row matching no rule event raises ``ValueError``."""
    rows = load_exceptions() if exceptions is None else list(exceptions)
    by_index: dict[str, list[date]] = {}
    for row in rows:
        by_index.setdefault(row["index_code"], []).append(_check_exception(row)[1])
    for code, days in by_index.items():
        events(code, min(days), max(days), today=date.max, verified={}, exceptions=rows)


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

    ``verified`` and ``exceptions`` default to the package data. An exception row of
    ``index_code`` that is invalid, or whose rule effective date is in ``[start, end]`` but
    matches no rule event of that type, raises ``ValueError`` (``validate_exceptions``)."""
    if index_code not in RULES:
        raise ValueError(f"no calendar rule for index {index_code!r}; known: {sorted(RULES)}")
    rule = RULES[index_code]
    verified = load_verified() if verified is None else verified
    exceptions = load_exceptions() if exceptions is None else exceptions
    moved = {_check_exception(r): r for r in exceptions if r.get("index_code") == index_code}
    consumed: set[tuple[str, date]] = set()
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
                consumed.add((kind, effective))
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
    unconsumed = sorted(k for k in moved if start <= k[1] <= end and k not in consumed)
    if unconsumed:
        raise ValueError(
            f"{index_code}: exception rows match no rule event (event_type, rule_effective_date):"
            f" {unconsumed}"
        )
    return sorted(out, key=lambda e: (e.effective_date, e.event_type))


def retirements(
    previous: pa.Table | None,
    *,
    natural_key: Sequence[str],
    current: Iterable[Mapping],
    in_scope: Callable[[Mapping], bool],
) -> list[dict]:
    """Retirement rows for ``previous`` (published rows of one dataset; the latest ``known_at``
    per ``natural_key`` is read): each latest row that is active, that ``in_scope`` accepts and
    whose natural key is absent from ``current`` (the new rows) comes back with ``is_active``
    false. The caller stamps ``known_at`` and the other provenance columns. ``in_scope`` is
    what this run regenerates in full: a row outside it is never retired."""
    if previous is None or not previous.num_rows:
        return []
    keys = {tuple(r[c] for c in natural_key) for r in current}
    latest: dict[tuple, dict] = {}
    for row in sorted(previous.to_pylist(), key=lambda r: r["known_at"]):
        latest[tuple(row[c] for c in natural_key)] = row
    return [
        {**row, "is_active": False}
        for key, row in latest.items()
        if row["is_active"] and key not in keys and in_scope(row)
    ]


def calendar_table(
    *,
    source_code: str,
    start: date,
    end_year: int,
    load_time: datetime,
    indices: Iterable[str] | None = None,
    previous: pa.Table | None = None,
    verified: Mapping[tuple[str, date], str | None] | None = None,
    exceptions: Iterable[Mapping[str, str]] | None = None,
) -> pa.Table:
    """The ruled ``indices`` (default: every one in ``RULES``) over ``[start, 31 Dec end_year]``
    as an INDEX_CALENDAR table.

    ``previous`` is the published calendar. Retirement is scoped to what this call regenerates:
    every latest active row of ``source_code`` whose ``index_code`` is in ``indices`` and whose
    ``valid_date`` is in ``[start, 31 Dec end_year]``, and whose key (index, event type,
    effective date) is absent from the new output, gets a retirement row (``is_active`` false).
    A previous row outside that range (an earlier year, a projection past a shorter horizon)
    or of another index is never retired."""
    from open_data_store.contracts.standard.market import INDEX_CALENDAR

    if load_time.tzinfo is None:
        raise ValueError("load_time must be timezone-aware")
    codes = list(RULES) if indices is None else sorted(set(indices))
    unknown = [c for c in codes if c not in RULES]
    if unknown:
        raise ValueError(f"no calendar rule for indices {unknown}; known: {sorted(RULES)}")
    today = load_time.astimezone(UTC).date()
    end = date(end_year, 12, 31)
    verified = load_verified() if verified is None else verified
    exceptions = load_exceptions() if exceptions is None else list(exceptions)
    stamp = {
        "known_at": load_time,
        "known_at_kind": KNOWN_AT_KIND,
        "known_at_basis": KNOWN_AT_BASIS,
        "source_code": source_code,
        "source_doc_id": None,
    }
    rows: list[dict] = []
    for code in codes:
        for ev in events(code, start, end, today=today, verified=verified, exceptions=exceptions):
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
                    **stamp,
                }
            )
    retired = retirements(
        previous,
        natural_key=INDEX_CALENDAR.natural_key,
        current=rows,
        in_scope=lambda r: (
            r["source_code"] == source_code
            and r["index_code"] in codes
            and start <= r["valid_date"] <= end
        ),
    )
    rows += [{**r, **stamp} for r in retired]
    return pa.Table.from_pylist(rows, schema=INDEX_CALENDAR.schema)
