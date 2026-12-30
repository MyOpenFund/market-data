"""The nightly check that the price repairs are still in the store.

A source may send a repaired day again: its row is newer than the repair and puts the wrong value
back. ``check_repairs`` does each night what ``market-data repair verify`` does by hand, for every
repair the store's ledger holds (``lake.ref.batches``, producer ``market-data-repair``), against the
copy ``repair apply --write`` left in the reports directory (``runs/<run id>/repair.csv``).

- Only the ledger says a repair is applied: one drafted, or landed and not published yet, is not
  looked at. No repair in the ledger: nothing to check, no file is read.
- A repair whose copy is absent, unreadable or of another number of rows than the ledger's batch is
  ``unread``, never held to be fine.
- A value that a later repair of the same field of the same row replaced is not counted, whatever
  the two values: the last repair alone says what must be stored. If that later repair is unread,
  the first one's values count as overwritten too.

A repair is named by the first characters of its file's SHA-256, never by a symbol or a value: the
result goes to the report and to the notification."""

from __future__ import annotations

import hashlib
from collections.abc import Collection
from dataclasses import dataclass, field
from pathlib import Path

from open_data_store.config import StoreConfig
from open_data_store.reader import Store

from market_data import pipeline
from market_data.repair.apply import by_key, holds
from market_data.repair.command import PRODUCER, _read, _series_filter
from market_data.repair.file import SHA256, TABLES, RepairLine, RepairRefused, read_repair

__all__ = ["REPAIR_REASONS", "RepairCheck", "check_repairs", "repair_line"]

OVERWRITTEN = "repair_overwritten"  # reason: the store no longer holds a repaired value
UNREAD = "repair_unread"  # reason: an applied repair whose file could not be read
FAILED = "repair_check_failed"  # reason: the check itself failed, nothing is known
REPAIR_REASONS = (OVERWRITTEN, UNREAD, FAILED)
COPY = "repair.csv"  # the name ``repair apply --write`` gives the copy
NAME_CHARS = 8


@dataclass(frozen=True)
class RepairCheck:
    """What a night's check found. ``overwritten``: repair -> its values the store no longer
    holds; ``unread``: the repairs whose file could not be read."""

    checked: int = 0  # the repairs of the ledger, unread ones included
    overwritten: dict[str, int] = field(default_factory=dict)
    unread: tuple[str, ...] = ()
    failed: str | None = None  # the exception's type when the check itself failed

    def reasons(self) -> set[str]:
        said = ((OVERWRITTEN, self.overwritten), (UNREAD, self.unread), (FAILED, self.failed))
        return {reason for reason, found in said if found}

    def report(self) -> dict:
        """The report's ``repairs``; its key ``failed`` is there only when the check failed."""
        found = {
            "checked": self.checked,
            "overwritten": dict(self.overwritten),
            "unread": list(self.unread),
        }
        return {**found, "failed": self.failed} if self.failed else found

    def step(self) -> str:
        """The step line of the report and of the dry run: ``none`` when no repair is applied."""
        state = "degraded" if self.reasons() else "ok" if self.checked else "none"
        if self.failed:
            return f"repairs: {state} error={self.failed}"
        return (
            f"repairs: {state} checked={self.checked} overwritten={len(self.overwritten)} "
            f"unread={len(self.unread)}"
        )


def repair_line(check: RepairCheck, reasons: Collection[str], max_names: int) -> list[str]:
    """The lines of the notification, empty when all is well. They come back every night while the
    trouble lasts, so they say whether something else (``reasons``: the night's) degraded it."""

    def said(what: str, names: list[str]) -> str:
        shown = names[: max(max_names, 0)]
        more = [f"and {len(names) - len(shown)} more"] if shown and len(names) > len(shown) else []
        listed = ": " + ", ".join([*shown, *more]) if shown else ""
        return f"{len(names)} price repair(s) {what}{listed}"

    lines = []
    if check.overwritten:
        lost = [f"{name} ({n} value(s))" for name, n in check.overwritten.items()]
        lines.append(said("overwritten", lost))
    if check.unread:
        lines.append(said("not checked, file not readable", list(check.unread)))
    if check.failed:
        lines.append(f"price repairs not checked: {check.failed}")
    if lines:
        other = [r for r in reasons if r not in REPAIR_REASONS]
        lines.append("other problems tonight: " + ("yes, see the reasons" if other else "none"))
    return lines


def _copy_of(reports: Path, run_id: str, rows: int) -> list[RepairLine] | None:
    """The lines of the copy; None when it cannot be read or does not hold the batch's ``rows``."""
    path = reports / pipeline.RUNS_DIR / run_id / COPY
    try:
        # the ledger's hash is the original file's; the copy is the tool's own writing of its lines
        lines = read_repair(path, hashlib.sha256(path.read_bytes()).hexdigest())
    except (OSError, RepairRefused):
        return None
    return lines if len({x.row_key for x in lines}) == rows else None


def check_repairs(cfg: StoreConfig, reports: Path) -> RepairCheck:
    """Every published repair against what the store holds now."""
    with Store.open(cfg) as store:
        applied = store.con.execute(
            # ``rows`` leaves out those the store already held
            "SELECT run_id, rows + coalesce(rows_skipped, 0) FROM lake.ref.batches "
            "WHERE producer = ? ORDER BY published_at, run_id",
            [PRODUCER],
        ).fetchall()
        copies = {run_id: _copy_of(reports, run_id, rows) for run_id, rows in applied}
        last: dict[tuple, tuple[str, RepairLine]] = {}  # a cell -> its last repair
        for run_id, lines in copies.items():
            for x in lines or ():
                last[(x.table, x.row_key, x.field)] = (run_id, x)
        lost: dict[str, int] = {}
        for name, contract in TABLES.items():
            mine = [(run_id, x) for run_id, x in last.values() if x.table == name]
            if not mine:
                continue
            wanted = _series_filter(
                [x.source_code for _, x in mine], [x.source_symbol for _, x in mine]
            )
            rows = by_key(_read(store, contract, wanted), contract.natural_key)
            for run_id, x in mine:
                if not holds(x, rows):
                    lost[run_id] = lost.get(run_id, 0) + 1
    return RepairCheck(
        checked=len(copies),
        overwritten={_name(run_id): lost[run_id] for run_id in copies if run_id in lost},
        unread=tuple(_name(run_id) for run_id, lines in copies.items() if lines is None),
    )


def _name(run_id: str) -> str:
    """The first characters of the file's hash, which ends the run id."""
    sha256 = run_id.rpartition("-")[2]
    return sha256[:NAME_CHARS] if SHA256.fullmatch(sha256) else "unnamed"
