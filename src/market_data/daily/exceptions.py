"""Reviewed exceptions file: a private CSV that explains missing index-member prices.

The job only reads it. A malformed file is an error listing every problem by row and column,
never the cell content (the file is private). Problem shapes: `file: not valid UTF-8`,
`header: missing column <name>`, `header: unexpected column at position <k>`,
`header: duplicate column at position <k>` (1-based; header text is never echoed),
`row <n>: wrong number of cells`, `row <n>: <column>: <rule>`.
"""

from __future__ import annotations

import csv
import re
from datetime import date
from pathlib import Path

import pyarrow as pa

EXCEPTION_COLUMNS = (
    "instrument_id",
    "session_from",
    "session_to",
    "reason",
    "evidence",
    "verified_by",
    "verified_at",
    "recheck_by",
)
EXCEPTION_REASONS = ("halted", "delisted", "acquired", "not_traded", "provider_missing", "other")

_DATE_COLUMNS = ("session_from", "session_to", "verified_at", "recheck_by")
_TEXT_COLUMNS = ("instrument_id", "evidence", "verified_by")
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")

_SCHEMA = pa.schema(
    [(c, pa.date32() if c in _DATE_COLUMNS else pa.string()) for c in EXCEPTION_COLUMNS]
)


class ExceptionsFileError(ValueError):
    """The exceptions file is malformed; `problems` lists row, column and rule (never a cell)."""

    def __init__(self, problems: list[str]) -> None:
        self.problems = list(problems)
        super().__init__("invalid exceptions file: " + "; ".join(self.problems))


def _parse_date(raw: str) -> date | None:
    if not _ISO_DATE.fullmatch(raw):
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return None


def load_exceptions(path: Path | None) -> pa.Table:
    """Load and validate the exceptions file; an empty table when no path is configured."""
    if path is None:
        return _SCHEMA.empty_table()
    try:
        with open(path, encoding="utf-8-sig", newline="") as f:
            rows = list(csv.reader(f))
    except UnicodeDecodeError:
        raise ExceptionsFileError(["file: not valid UTF-8"]) from None
    header = [c.strip() for c in rows[0]] if rows else []
    problems = [f"header: missing column {c}" for c in EXCEPTION_COLUMNS if c not in header]
    seen: set[str] = set()
    for k, c in enumerate(header, start=1):
        if c not in EXCEPTION_COLUMNS:
            problems.append(f"header: unexpected column at position {k}")
        elif c in seen:
            problems.append(f"header: duplicate column at position {k}")
        seen.add(c)
    if problems:
        raise ExceptionsFileError(problems)

    index = {c: header.index(c) for c in EXCEPTION_COLUMNS}
    data: dict[str, list] = {c: [] for c in EXCEPTION_COLUMNS}
    for n, cells in enumerate((r for r in rows[1:] if r), start=1):
        if len(cells) != len(header):
            problems.append(f"row {n}: wrong number of cells")
            continue
        row_problems: list[str] = []
        parsed: dict[str, object] = {}
        for col in EXCEPTION_COLUMNS:
            raw = cells[index[col]].strip()
            if col in _DATE_COLUMNS:
                d = _parse_date(raw)
                if d is None:
                    row_problems.append(f"row {n}: {col}: not a YYYY-MM-DD date")
                elif col == "session_to" and parsed["session_from"] is not None:
                    if d < parsed["session_from"]:  # type: ignore[operator]
                        row_problems.append(f"row {n}: session_to: before session_from")
                parsed[col] = d
            elif col == "reason":
                if raw not in EXCEPTION_REASONS:
                    row_problems.append(f"row {n}: reason: not one of the allowed reasons")
                parsed[col] = raw
            else:
                if not raw:
                    row_problems.append(f"row {n}: {col}: empty")
                parsed[col] = raw
        problems += row_problems
        for col in EXCEPTION_COLUMNS:
            data[col].append(parsed[col])
    if problems:
        raise ExceptionsFileError(problems)
    return pa.table(data, schema=_SCHEMA)


def exception_covers(exceptions: pa.Table, instrument_id: str, session: date) -> bool:
    """True when a row covers this instrument on this session (inclusive range)."""
    for iid, a, b in zip(
        exceptions.column("instrument_id").to_pylist(),
        exceptions.column("session_from").to_pylist(),
        exceptions.column("session_to").to_pylist(),
        strict=True,
    ):
        if iid == instrument_id and a <= session <= b:
            return True
    return False


def to_recheck(exceptions: pa.Table, today: date) -> pa.Table:
    """Rows whose `recheck_by` is before `today`: they still explain, but are to be re-verified."""
    mask = [d < today for d in exceptions.column("recheck_by").to_pylist()]
    return exceptions.filter(pa.array(mask, type=pa.bool_()))
