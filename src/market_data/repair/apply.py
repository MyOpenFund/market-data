"""Check a repair against the stored rows and build the rows that replace them. Pure: no store.

A stored value is compared exactly with the file's ``old_value``: a repair written for another
state of the store, or already applied, is refused as a whole. The new row is the stored one with
the changed fields replaced, known from the instant of the repair: a read at an earlier date still
gives the old value."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from datetime import date, datetime
from typing import Any

import pyarrow as pa
from open_data_store.market._mapping import resolve, symbol_mappings

from market_data.repair.file import (
    ADD,
    PRICE_FIELDS,
    TABLES,
    RepairLine,
    RepairRefused,
)

Rows = dict[tuple, dict[str, Any]]
# How a repair stamps its rows; no producer of prices or actions uses this basis
REPAIR_BASIS = "load_time"


def instruments_on(
    identifiers: pa.Table, pairs: Iterable[tuple[str, date]]
) -> dict[tuple[str, date], str | None]:
    """(token, day) -> the one instrument the store maps it to; None when none or several."""
    mappings = symbol_mappings(identifiers)
    out: dict[tuple[str, date], str | None] = {}
    for token, day in pairs:
        try:
            out[(token, day)] = resolve(mappings, token, day)
        except ValueError:  # several: its text names them
            out[(token, day)] = None
    return out


def by_key(stored: pa.Table, natural_key: Sequence[str]) -> Rows:
    return {tuple(r[k] for k in natural_key): r for r in stored.to_pylist()}


def holds(line: RepairLine, rows: Rows) -> bool:
    """The store holds the line's new value."""
    row = rows.get(line.row_key)
    return row is not None and row[line.field] == line.new_value


def _consistent(row: dict[str, Any]) -> bool:
    given = [row[f] for f in PRICE_FIELDS if row[f] is not None]
    low, high = row["low"], row["high"]
    return (low is None or low <= min(given)) and (high is None or high >= max(given))


def _refuse(code: str, bad: list[tuple[int, str]]) -> None:
    if bad:
        raise RepairRefused(code, bad)


def plan_repair(
    lines: Sequence[RepairLine], stored: pa.Table, identifiers: pa.Table, known_at: datetime
) -> pa.Table:
    """The rows to publish (contract schema), or ``RepairRefused``; never a part of them.

    ``stored``: the latest row per natural key of the series concerned, in the contract's schema."""
    contract = TABLES[lines[0].table]
    rows = by_key(stored, contract.natural_key)
    numbered = list(enumerate(lines, start=2))
    if all(holds(line, rows) for line in lines):
        raise RepairRefused("already_repaired")
    _refuse(
        "row_missing",
        [(n, "") for n, x in numbered if x.change != ADD and x.row_key not in rows],
    )
    _refuse("row_exists", [(n, "") for n, x in numbered if x.change == ADD and x.row_key in rows])
    _refuse(
        "old_value_mismatch",
        [
            (n, f"stored {rows[x.row_key][x.field]!r}, expected {x.old_value!r}")
            for n, x in numbered
            if x.change != ADD and rows[x.row_key][x.field] != x.old_value
        ],
    )
    found = instruments_on(identifiers, [(x.token, x.valid_date) for x in lines])
    _refuse(
        "instrument_mismatch",
        [
            (n, f"the store maps it to {found[(x.token, x.valid_date)]}")
            for n, x in numbered
            if found[(x.token, x.valid_date)] != x.instrument_id
        ],
    )
    _refuse(
        "known_at_not_later",
        [
            (n, "")
            for n, x in numbered
            if x.change != ADD and rows[x.row_key]["known_at"] >= known_at
        ],
    )
    changed: Rows = {}
    for _, line in numbered:
        if line.row_key not in changed:
            base = rows.get(line.row_key)
            if base is None:  # an added split: what is not said stays null
                base = dict.fromkeys(contract.schema.names)
                base.update(zip(contract.natural_key, line.row_key, strict=True))
            changed[line.row_key] = {
                **base,
                "known_at": known_at,
                "known_at_kind": "collected",
                "known_at_basis": REPAIR_BASIS,
            }
        changed[line.row_key][line.field] = line.new_value
    if contract is TABLES["prices"]:
        _refuse(
            "inconsistent_row",
            [
                (n, "low, close and high no longer agree")
                for n, x in numbered
                if _consistent(rows[x.row_key]) and not _consistent(changed[x.row_key])
            ],
        )
    ordered = [changed[k] for k in sorted(changed)]
    return pa.Table.from_pylist(ordered, schema=contract.schema)
