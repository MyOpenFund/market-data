"""The repair file: one CSV line per changed value, identified by the SHA-256 of its bytes.

It holds vendor prices: private, never inside a git checkout. ``RepairRefused`` says why a repair
is refused with a code and a count only; the lines concerned are in ``.lines``, for the private
run directory."""

from __future__ import annotations

import csv
import hashlib
import io
import math
import os
import re
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import astuple, dataclass, fields
from datetime import date
from pathlib import Path

from open_data_store.contracts.base import Contract
from open_data_store.contracts.standard.market import CORPORATE_ACTIONS, PER_SHARE_BASES, PRICES

SET, ADD = "set", "add"
PRICE_FIELDS = ("open", "high", "low", "close")
ACTION_FIELDS = ("amount", "per_share_basis", "currency")
SPLIT, SPIN_OFF = "split", "spin_off"
SPLIT_FIELDS = ("ratio_old", "ratio_new")
TABLES: dict[str, Contract] = {c.name: c for c in (PRICES, CORPORATE_ACTIONS)}
NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,62}\.csv")
SHA256 = re.compile(r"[0-9a-f]{64}")
CURRENCY = re.compile(r"[A-Z]{3}|GBp")

Value = float | str | None


class RepairRefused(ValueError):
    """A repair refused as a whole. The text holds the code and a count, never a label or value."""

    def __init__(self, code: str, lines: Iterable[tuple[int, str]] = ()) -> None:
        self.code = code
        self.lines = list(lines)  # (line number in the file, detail): private
        super().__init__(f"{code} ({len(self.lines)} line(s))" if self.lines else code)


@dataclass(frozen=True)
class RepairLine:
    change: str
    table: str
    source_code: str
    source_symbol: str
    instrument_id: str
    valid_date: date
    action_type: str | None
    action_seq: int | None
    field: str
    old_value: Value
    new_value: Value
    reason: str

    @property
    def row_key(self) -> tuple:
        """The stored row the line is about: the contract's natural key."""
        return tuple(getattr(self, k) for k in TABLES[self.table].natural_key)

    @property
    def token(self) -> str:
        return f"{self.source_code}:{self.source_symbol}"


COLUMNS = tuple(f.name for f in fields(RepairLine))


def refuse_git_checkout(path: Path | str) -> Path:
    """``path`` resolved; ``RepairRefused`` when it is inside a git checkout."""
    resolved = Path(path).expanduser().resolve()
    if any((parent / ".git").exists() for parent in (resolved, *resolved.parents)):
        raise RepairRefused("inside_git_checkout")
    return resolved


def checked_path(path: Path | str) -> Path:
    resolved = refuse_git_checkout(path)
    if not NAME.fullmatch(Path(path).name):
        raise RepairRefused("bad_file_name")
    return resolved


def _number(text: str) -> float:
    value = float(text)
    if not math.isfinite(value) or value <= 0:
        raise ValueError("not a positive finite number")
    return value


def _parse(row: dict[str, str]) -> RepairLine:
    change, table, field = row["change"], row["table"], row["field"]
    if change not in (SET, ADD):
        raise ValueError("change")
    if table not in TABLES:
        raise ValueError("table")
    action = table == CORPORATE_ACTIONS.name
    if change == ADD:
        allowed = SPLIT_FIELDS if action else ()
    else:
        allowed = ACTION_FIELDS if action else PRICE_FIELDS
    if field not in allowed:
        raise ValueError("field")
    for name in ("source_code", "source_symbol", "instrument_id", "reason"):
        if not row[name].strip():
            raise ValueError(f"{name} is empty")
    if action:
        if not row["action_type"] or not re.fullmatch(r"[0-9]{1,4}", row["action_seq"]):
            raise ValueError("action_type and action_seq are needed")
        if change == ADD and (row["action_type"], row["action_seq"]) != (SPLIT, "0"):
            raise ValueError("only a split of sequence 0 can be added")
    elif row["action_type"] or row["action_seq"]:
        raise ValueError("a price has no action")

    # A spin-off may have no value: its amount can be given, or taken back as unknown. The currency
    # and the basis are filled with it (or emptied by an undo); the currency is never changed.
    spin_off = change == SET and row["action_type"] == SPIN_OFF
    if field == "currency" and not (spin_off and bool(row["old_value"]) != bool(row["new_value"])):
        raise ValueError("a currency is only filled or emptied, on a spin-off")
    may_be_empty = spin_off and field in ACTION_FIELDS

    def value(text: str) -> Value:
        if may_be_empty and not text:
            return None
        if field == "currency":
            if not CURRENCY.fullmatch(text):
                raise ValueError("currency")
            return text
        if field == "per_share_basis":
            if text not in PER_SHARE_BASES:
                raise ValueError("per_share_basis")
            return text
        return _number(text)

    if change == ADD and row["old_value"]:
        raise ValueError("an added row has no old value")
    old = None if change == ADD else value(row["old_value"])
    new = value(row["new_value"])
    if old == new:
        raise ValueError("nothing changes")
    return RepairLine(
        change=change,
        table=table,
        source_code=row["source_code"],
        source_symbol=row["source_symbol"],
        instrument_id=row["instrument_id"],
        valid_date=date.fromisoformat(row["valid_date"]),
        action_type=row["action_type"] or None,
        action_seq=int(row["action_seq"]) if action else None,
        field=field,
        old_value=old,
        new_value=new,
        reason=row["reason"],
    )


def _check_together(lines: Sequence[RepairLine]) -> list[tuple[int, str]]:
    """What no line shows alone; line 1 of the file is its header."""
    bad = []
    seen: set[tuple] = set()
    by_row: dict[tuple, list[tuple[int, RepairLine]]] = defaultdict(list)
    for n, line in enumerate(lines, start=2):
        if line.table != lines[0].table:
            bad.append((n, "a second table: one per file"))
        cell = (line.table, line.row_key, line.field)
        if cell in seen:
            bad.append((n, "the same value twice"))
        seen.add(cell)
        by_row[(line.table, line.row_key)].append((n, line))
    for group in by_row.values():
        first = group[0][1]
        if len({(x.instrument_id, x.change) for _, x in group}) > 1:
            bad.append((group[0][0], "one row, two instruments or two kinds of change"))
        elif first.change == ADD:
            ratios = {x.field: x.new_value for _, x in group}
            if set(ratios) != set(SPLIT_FIELDS) or len(set(ratios.values())) != 2:
                bad.append((group[0][0], "an added split needs two different ratios"))
    return bad


def read_repair(path: Path | str, sha256: str) -> list[RepairLine]:
    """The lines of the file whose bytes have this hash; ``RepairRefused`` otherwise."""
    resolved = checked_path(path)
    if not SHA256.fullmatch(sha256):
        raise RepairRefused("bad_sha256")
    raw = resolved.read_bytes()  # hashed and parsed from the same bytes
    if hashlib.sha256(raw).hexdigest() != sha256:
        raise RepairRefused("hash_mismatch")
    try:
        rows = list(csv.reader(io.StringIO(raw.decode("utf-8"), newline=""), strict=True))
    except (UnicodeDecodeError, csv.Error):
        raise RepairRefused("malformed") from None
    if not rows or tuple(rows[0]) != COLUMNS:
        raise RepairRefused("malformed", [(1, "header")])
    lines, bad = [], []
    for n, cells in enumerate(rows[1:], start=2):
        if len(cells) != len(COLUMNS):
            bad.append((n, "number of cells"))
            continue
        try:
            lines.append(_parse(dict(zip(COLUMNS, cells, strict=True))))
        except ValueError as exc:
            bad.append((n, str(exc)))
    if not bad:
        bad = _check_together(lines) if lines else [(1, "no line")]
    if bad:
        raise RepairRefused("malformed", bad)
    return lines


def _text(value: object) -> str:
    if value is None:
        return ""
    return repr(value) if isinstance(value, float) else str(value)


def repair_bytes(lines: Sequence[RepairLine]) -> bytes:
    """The file of these lines."""
    out = io.StringIO(newline="")
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(COLUMNS)
    writer.writerows([_text(v) for v in astuple(line)] for line in lines)
    return out.getvalue().encode("utf-8")


def write_repair(path: Path | str, lines: Sequence[RepairLine]) -> str:
    """Write a new private file (mode 0600, never over an existing one); returns its SHA-256."""
    resolved, raw = checked_path(path), repair_bytes(lines)
    try:
        fd = os.open(resolved, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        raise RepairRefused("file_exists") from None
    with os.fdopen(fd, "wb") as f:
        f.write(raw)
    return hashlib.sha256(raw).hexdigest()
