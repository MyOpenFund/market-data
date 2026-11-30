"""Public dated index changes, confirmed against the export's month-end snapshots.

A public change (an entry or an exit, with a ticker, a name and a date) is confirmed when exactly
one member of the matching snapshot transition fits it. The window is the pair of consecutive
snapshots ``P < E <= D`` of the index (``E`` the normalised effective date). An add is matched among
members present in ``D`` only, a remove among members present in ``P`` only. Matching is on the
normalised ticker first, then on the normalised name (``difflib`` ratio >= ``name_threshold``,
a documented parameter, ``0 < name_threshold <= 1``). A row with two equally good candidates
stays unconfirmed.

Matching is one-to-one within a window. Rows claiming the same member for the same change in
the same window with the same normalised effective date are one claim: the first row confirms
it and the others are counted as ``public_duplicates`` (a file listing a change twice, or once
on the review's Friday and once on its effective Monday). Claims of one member with distinct
dates are a conflict: none of those rows is confirmed.

Counts (``ConfirmResult.counts``, per index and year): ``snapshot_adds`` / ``snapshot_removes``
(members entering / leaving between consecutive snapshots, by the year of the later snapshot),
``public_rows``, ``confirmed``, ``public_duplicates`` and ``public_unconfirmed`` (by the year of
the normalised date; ``confirmed + public_duplicates + public_unconfirmed = public_rows``), and
``transitions_unconfirmed`` (snapshot adds and removes no public row confirmed). The snapshot
counts are by ``member_id``: a member whose export id changes between two snapshots (a rename,
a venue change) appears as one remove and one add, so ``snapshot_adds``, ``snapshot_removes``
and ``transitions_unconfirmed`` overstate the real undated changes.
"""

from __future__ import annotations

import csv
import re
from bisect import bisect_left
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from difflib import SequenceMatcher
from pathlib import Path

import pyarrow as pa

from market_data.index_calendar import (
    KNOWN_AT_BASIS,
    KNOWN_AT_KIND,
    RULES,
    events,
    retirements,
)
from market_data.tokens import token

PUBLIC_CHANGES_COLUMNS = (
    "index_code",
    "change",
    "ticker",
    "name",
    "effective_date",
    "reason",
    "reference",
    "evidence_source",
)
CHANGES = ("add", "remove")
DEFAULT_NAME_THRESHOLD = 0.85
# A date is looked up against calendar events whose effective date is at most this far after it.
_EVENT_LOOKAHEAD = timedelta(days=10)
_CORPORATE_WORDS = frozenset(
    {"inc", "corp", "corporation", "co", "company", "ltd", "plc", "group", "holdings", "the"}
)
_SHARE_CLASS = re.compile(r"\bclass [abc]$")

_CONFIRMED_SCHEMA = pa.schema(
    [
        ("index_code", pa.string()),
        ("member_id", pa.string()),
        ("change", pa.string()),
        ("effective_date", pa.date32()),
        ("reason", pa.string()),
        ("reference", pa.string()),
        ("evidence_source", pa.string()),
    ]
)
_COUNTS_COLUMNS = (
    "snapshot_adds",
    "snapshot_removes",
    "public_rows",
    "confirmed",
    "public_duplicates",
    "public_unconfirmed",
    "transitions_unconfirmed",
)
_COUNTS_SCHEMA = pa.schema(
    [("index_code", pa.string()), ("year", pa.int32())] + [(c, pa.int64()) for c in _COUNTS_COLUMNS]
)


@dataclass(frozen=True)
class ConfirmResult:
    confirmed: pa.Table
    counts: pa.Table


def read_public_changes(path: Path) -> pa.Table:
    """The public changes CSV as a table; bad columns, changes or undated rows raise."""
    with Path(path).open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        missing = [c for c in PUBLIC_CHANGES_COLUMNS if c not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"public changes file lacks columns: {missing}")
        rows = list(reader)
    out: dict[str, list] = {c: [] for c in PUBLIC_CHANGES_COLUMNS}
    for line, row in enumerate(rows, start=2):
        if row["change"] not in CHANGES:
            raise ValueError(f"line {line}: unknown change {row['change']!r}; expected {CHANGES}")
        if not (row["effective_date"] or "").strip():
            raise ValueError(f"line {line}: undated row")
        try:
            row["effective_date"] = date.fromisoformat(row["effective_date"].strip())
        except ValueError as exc:
            raise ValueError(f"line {line}: bad date {row['effective_date']!r}") from exc
        for c in PUBLIC_CHANGES_COLUMNS:
            value = row[c]
            out[c].append(value if c == "effective_date" else (value or None))
    schema = pa.schema(
        [(c, pa.date32() if c == "effective_date" else pa.string()) for c in PUBLIC_CHANGES_COLUMNS]
    )
    return pa.Table.from_pydict(out, schema=schema)


def _norm_ticker(value: str | None) -> str:
    return re.sub(r"[./\s]+", "-", (value or "").strip().upper())


def _norm_name(value: str | None) -> str:
    text = re.sub(r"[^\w\s]", "", (value or "").lower())
    text = " ".join(text.split())
    while True:
        stripped = _SHARE_CLASS.sub("", text).strip()
        words = stripped.split()
        if words and words[-1] in _CORPORATE_WORDS and len(words) > 1:
            stripped = " ".join(words[:-1])
        if stripped == text:
            return text
        text = stripped


def _date_normaliser(today: date, sessions):
    """``(index_code, day) -> date``: the effective date of the calendar event whose last old
    session is ``day`` (effective date at most ``_EVENT_LOOKAHEAD`` after it), else ``day``
    rolled by ``sessions``; an unruled index keeps ``day``. The events are built once per
    (index, year) and reused for every row of the call."""
    cache: dict[tuple[str, int], dict[date, date]] = {}

    def normalise(index_code: str, day: date) -> date:
        if index_code not in RULES:
            return day
        key = (index_code, day.year)
        if key not in cache:
            lookup: dict[date, date] = {}
            year_end = date(day.year, 12, 31) + _EVENT_LOOKAHEAD
            for ev in events(index_code, date(day.year, 1, 1), year_end, today=today):
                lookup.setdefault(ev.last_old_session, ev.effective_date)
            cache[key] = lookup
        effective = cache[key].get(day)
        if effective is not None and day <= effective <= day + _EVENT_LOOKAHEAD:
            return effective
        return sessions(index_code, day)

    return normalise


_CAL_START, _CAL_END = date(1990, 1, 1), date(2100, 12, 31)


def _session_roller():
    """``(index_code, day) -> day`` rolled forward to the next session of the index's exchange.

    A day outside the session calendar's range is returned unchanged (never rolled, never raises).
    """
    import pandas as pd

    from market_data._calendars import calendar

    cache: dict[str, object] = {}

    def roll(index_code: str, day: date) -> date:
        mic = RULES[index_code].mic
        if mic not in cache:
            cache[mic] = calendar(mic, _CAL_START, _CAL_END)
        if not _CAL_START <= day <= _CAL_END:
            return day
        return cache[mic].date_to_session(pd.Timestamp(day), direction="next").date()

    return roll


def confirm_changes(
    public: pa.Table,
    snapshots: pa.Table,
    securities: pa.Table,
    *,
    today: date,
    name_threshold: float = DEFAULT_NAME_THRESHOLD,
) -> ConfirmResult:
    """Confirm public rows against the snapshot transitions (see the module docstring)."""
    if (
        isinstance(name_threshold, bool)
        or not isinstance(name_threshold, int | float)
        or not 0 < name_threshold <= 1
    ):
        raise ValueError(f"name_threshold must be in (0, 1], got {name_threshold!r}")
    members: dict[str, dict[date, set[str]]] = defaultdict(lambda: defaultdict(set))
    for r in snapshots.select(["index", "date", "member_id"]).to_pylist():
        members[r["index"]][r["date"]].add(r["member_id"])
    info = {
        r["member_id"]: (_norm_ticker(r["last_ticker"]), _norm_name(r["name"]))
        for r in securities.select(["member_id", "name", "last_ticker"]).to_pylist()
    }

    def keys_of(member_id: str) -> tuple[set[str], str]:
        last_ticker, name = info.get(member_id, ("", ""))
        tickers = {_norm_ticker(member_id.split()[0]), last_ticker} - {""}
        return tickers, name

    normalise = _date_normaliser(today, _session_roller())
    rows = []
    for r in public.to_pylist():
        r["effective"] = normalise(r["index_code"], r["effective_date"])
        r["year"] = r["effective"].year
        rows.append(r)

    # Per (index, transition) bookkeeping.
    transitions: dict[tuple[str, date], dict[str, set[str]]] = {}
    for code, by_date in members.items():
        dates = sorted(by_date)
        for prev, nxt in zip(dates, dates[1:], strict=False):
            transitions[(code, nxt)] = {
                "add": by_date[nxt] - by_date[prev],
                "remove": by_date[prev] - by_date[nxt],
            }

    picks: list[tuple[dict, tuple[str, date] | None, str | None]] = []
    for r in rows:
        code = r["index_code"]
        dates = sorted(members.get(code, {}))
        i = bisect_left(dates, r["effective"])  # first snapshot D >= E
        if i >= len(dates) or i == 0:
            picks.append((r, None, None))
            continue
        window = (code, dates[i])
        candidates = transitions[window][r["change"]]
        picks.append((r, window, _match(r, candidates, keys_of, name_threshold)))

    # One claim per (window, change, member, normalised date); distinct dates conflict.
    claims: dict[tuple, set[date]] = defaultdict(set)
    for r, window, member in picks:
        if member is not None:
            claims[(window, r["change"], member)].add(r["effective"])

    confirmed: list[dict] = []
    matched: set[tuple] = set()
    duplicates: list[dict] = []
    for r, window, member in picks:
        key = (window, r["change"], member)
        if member is None or len(claims[key]) > 1:
            continue
        if key in matched:
            duplicates.append(r)
            continue
        matched.add(key)
        confirmed.append(
            {
                "index_code": r["index_code"],
                "member_id": member,
                "change": r["change"],
                "effective_date": r["effective"],
                "reason": r["reason"],
                "reference": r["reference"],
                "evidence_source": r["evidence_source"],
            }
        )

    stats: dict[tuple[str, int], dict[str, int]] = defaultdict(
        lambda: dict.fromkeys(_COUNTS_COLUMNS, 0)
    )
    for (code, nxt), moved in transitions.items():
        s = stats[(code, nxt.year)]
        s["snapshot_adds"] += len(moved["add"])
        s["snapshot_removes"] += len(moved["remove"])
        for change in CHANGES:
            s["transitions_unconfirmed"] += sum(
                1 for m in moved[change] if ((code, nxt), change, m) not in matched
            )
    for r, _, _ in picks:
        stats[(r["index_code"], r["year"])]["public_rows"] += 1
    for c in confirmed:
        stats[(c["index_code"], c["effective_date"].year)]["confirmed"] += 1
    for r in duplicates:
        stats[(r["index_code"], r["year"])]["public_duplicates"] += 1
    for s in stats.values():
        s["public_unconfirmed"] = s["public_rows"] - s["confirmed"] - s["public_duplicates"]

    count_rows = [
        {"index_code": code, "year": year, **s} for (code, year), s in sorted(stats.items())
    ]
    return ConfirmResult(
        pa.Table.from_pylist(confirmed, schema=_CONFIRMED_SCHEMA),
        pa.Table.from_pylist(count_rows, schema=_COUNTS_SCHEMA),
    )


def _match(row: dict, candidates: set[str], keys_of, name_threshold: float) -> str | None:
    """The one candidate fitting ``row`` (ticker, then name), or None when none or ambiguous."""
    ticker = _norm_ticker(row["ticker"])
    if ticker:
        hits = sorted(m for m in candidates if ticker in keys_of(m)[0])
        if hits:
            return hits[0] if len(hits) == 1 else None
    name = _norm_name(row["name"])
    if not name:
        return None
    scored = sorted(
        (
            (SequenceMatcher(None, name, keys_of(m)[1]).ratio(), m)
            for m in candidates
            if keys_of(m)[1]
        ),
        reverse=True,
    )
    scored = [s for s in scored if s[0] >= name_threshold]
    if not scored or (len(scored) > 1 and scored[1][0] == scored[0][0]):
        return None
    return scored[0][1]


def changes_table(
    confirmed: pa.Table,
    *,
    source_code: str,
    snapshot_source_code: str,
    salt: bytes,
    load_time: datetime,
    previous: pa.Table | None = None,
    indices: Iterable[str] | None = None,
) -> pa.Table:
    """``confirmed`` as an INDEX_CHANGES table; the member id is replaced by its token.

    ``reason`` and ``reference`` are published null: a public file's free text and URLs often
    name the company, which next to the token would undo it. They stay in ``confirmed`` (the
    caller keeps it private); ``evidence_source`` is published.

    ``previous`` is the published ``index_changes`` (``indices`` is then required: the indices
    this run confirms against). Every latest active row of ``source_code`` and
    ``snapshot_source_code`` whose ``index_code`` is in ``indices`` and whose natural key is
    absent from the new confirmed set gets a retirement row (``is_active`` false): the confirmed
    set of a run replaces the previous one, so a run must be given the complete public changes,
    and a change no longer confirmed (its public row dropped, or now ambiguous) is retired."""
    from open_data_store.contracts.standard.market import INDEX_CHANGES

    if load_time.tzinfo is None:
        raise ValueError("load_time must be timezone-aware")
    if previous is not None and indices is None:
        raise ValueError("changes_table: previous needs indices (the retirement scope)")
    codes = set(indices or ())
    load_time = load_time.astimezone(UTC)
    rows = [
        {
            "index_code": r["index_code"],
            "snapshot_source_code": snapshot_source_code,
            "source_symbol": token(snapshot_source_code, r["member_id"], salt),
            "change": r["change"],
            "reason": None,
            "reference": None,
            "evidence_source": r["evidence_source"],
            "is_active": True,
            "known_at_basis": KNOWN_AT_BASIS,
            "valid_date": r["effective_date"],
            "known_at": load_time,
            "known_at_kind": KNOWN_AT_KIND,
            "source_code": source_code,
            "source_doc_id": None,
        }
        for r in confirmed.to_pylist()
    ]
    retired = retirements(
        previous,
        natural_key=INDEX_CHANGES.natural_key,
        current=rows,
        in_scope=lambda r: (
            r["source_code"] == source_code
            and r["snapshot_source_code"] == snapshot_source_code
            and r["index_code"] in codes
        ),
    )
    stamp = {
        "known_at": load_time,
        "known_at_kind": KNOWN_AT_KIND,
        "known_at_basis": KNOWN_AT_BASIS,
        "source_doc_id": None,
    }
    rows += [{**r, **stamp} for r in retired]
    return pa.Table.from_pylist(rows, schema=INDEX_CHANGES.schema)
