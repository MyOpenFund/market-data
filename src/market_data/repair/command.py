"""``market-data repair draft | apply | verify``: change stored values once, from a hashed file.

``draft --orders FILE --out FILE`` writes a repair file from orders; its evidence, refused orders
included, goes to the private run directory. ``apply --file FILE --sha256 HASH`` checks the file
against the store (a dry run unless ``--write``, which lands one batch for the publisher).
``verify`` says, once published, that the store holds the new values. Exit 0 done, 1 refused or
error, 3 ``verify`` not satisfied.

What is printed holds counts and codes only: no symbol, value or file name, and of an unexpected
error its type only. ``apply --write`` holds the daily job's lock then the publisher's, so nothing
is published between the read of the store and the landing. The log of a repair is its row in
``lake.ref.batches`` (producer ``PRODUCER``, run id ending with the file's hash)."""

from __future__ import annotations

import argparse
import contextlib
import csv
import fcntl
import io
import json
import os
import sys
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
from open_data_store.config import StoreConfig
from open_data_store.contracts.base import Contract
from open_data_store.contracts.standard.market import (
    CORPORATE_ACTIONS,
    INSTRUMENT_IDENTIFIERS,
    PRICES,
)
from open_data_store.reader import Store
from open_data_store.reader.api import UnknownDataset
from open_data_store.writer.batch import write_batch

from market_data import pipeline
from market_data.daily._steps import conform_to_contract
from market_data.repair.apply import by_key, holds, plan_repair
from market_data.repair.draft import draft, series_of
from market_data.repair.file import (
    SHA256,
    TABLES,
    RepairLine,
    RepairRefused,
    checked_path,
    read_repair,
    refuse_git_checkout,
    repair_bytes,
    write_repair,
)

PRODUCER = "market-data-repair"
PUBLISHER_LOCK = ".publisher.lock"  # in the landing; the publisher's own
EXIT_OK, EXIT_ERROR, EXIT_UNVERIFIED = 0, 1, 3


def add_parser(sub: Any, common: argparse.ArgumentParser, landing: argparse.ArgumentParser) -> None:
    p = sub.add_parser("repair", help="change wrong stored prices or actions, once")
    actions = p.add_subparsers(dest="action", required=True)
    d = actions.add_parser("draft", parents=[common], help="write a repair file from orders")
    d.add_argument("--orders", type=Path, required=True, help="JSON list of orders (private)")
    d.add_argument("--out", type=Path, required=True, help="the repair file to create (private)")
    for name, text in (("apply", "check a repair, land it"), ("verify", "is it in the store?")):
        a = actions.add_parser(name, parents=[common, landing], help=text)
        a.add_argument("--file", type=Path, required=True)
        a.add_argument("--sha256", required=True, help="the file's hash, printed by draft")


def _read(store: Store, contract: Contract, filters: dict[str, Any] | None = None) -> pa.Table:
    """The latest rows of ``contract``, in its schema; empty when it was never published."""
    name = contract.table_name
    try:
        published = store.is_published(name)
    except UnknownDataset:
        published = False
    if not published:
        return contract.schema.empty_table()
    return conform_to_contract(store.read_asof(name, datetime.now(UTC), filters=filters), contract)


def _series_filter(codes: Sequence[str], symbols: Sequence[str]) -> dict[str, Any]:
    return {"source_code": sorted(set(codes)), "source_symbol": sorted(set(symbols))}


def _applied(store: Store, sha256: str) -> int:
    """Batches of this repair in the store's ledger. ``sha256`` is 64 hex characters."""
    return store.con.execute(
        "SELECT count(*) FROM lake.ref.batches WHERE producer = ? AND run_id LIKE ?",
        [PRODUCER, f"%-repair-{sha256}"],
    ).fetchall()[0][0]


def _waiting(landing: Path) -> bool:
    """A prices or actions batch not published yet: the store read would miss it."""
    return any(
        p.is_dir() and not p.name.startswith(".tmp-")
        for table in TABLES.values()
        if (landing / table.table_name).is_dir()
        for p in (landing / table.table_name).iterdir()
    )


@contextlib.contextmanager
def _locked(path: Path, code: str) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RepairRefused(code) from None
        yield


def _reports(args: argparse.Namespace) -> Path | None:
    from market_data.cli import _reports as reports_of

    path = reports_of(args)
    return None if path is None else refuse_git_checkout(path)


def _needed_reports(args: argparse.Namespace) -> Path:
    path = _reports(args)
    if path is None:
        raise RepairRefused("no_reports_directory")
    return path


def _private(directory: Path, name: str, raw: bytes) -> None:
    with os.fdopen(
        os.open(directory / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
    ) as f:
        f.write(raw)


def _json(data: Any) -> bytes:
    return (json.dumps(data, indent=2, default=str) + "\n").encode()


def _save_refusals(reports: Path | None, run_id: str, refused: RepairRefused) -> None:
    if reports is None or not refused.lines:
        return
    out = io.StringIO(newline="")
    writer = csv.writer(out)
    writer.writerow(("line", "code", "detail"))
    writer.writerows((n, refused.code, detail) for n, detail in refused.lines)
    _private(pipeline._run_dir(reports, run_id), "refusals.csv", out.getvalue().encode())


def _check(lines: list[RepairLine], sha256: str, cfg: StoreConfig, known_at: datetime) -> pa.Table:
    """The batch of a repair, from one read of the store."""
    with Store.open(cfg) as store:
        if _applied(store, sha256):
            raise RepairRefused("already_applied")
        wanted = _series_filter([x.source_code for x in lines], [x.source_symbol for x in lines])
        stored = _read(store, TABLES[lines[0].table], wanted)
        identifiers = _read(store, INSTRUMENT_IDENTIFIERS)
    return plan_repair(lines, stored, identifiers, known_at)


def _apply(args: argparse.Namespace, run_id: str, reports: Path | None) -> str:
    cfg = StoreConfig.from_env()
    lines = read_repair(args.file, args.sha256)
    landing = refuse_git_checkout(pipeline.landing_root(args.landing))
    refuse_git_checkout(cfg.landing)
    # a staged landing is pushed later: the store's own must be quiet too
    landings = list(dict.fromkeys((landing.resolve(), cfg.landing.resolve())))

    def checked() -> pa.Table:
        if any(_waiting(x) for x in landings):
            raise RepairRefused("landing_not_empty")
        return _check(lines, args.sha256, cfg, datetime.now(UTC))

    if not args.write:
        batch = checked()
        return f"ok (dry run) table={lines[0].table} rows={batch.num_rows} lines={len(lines)}"
    from market_data.cli import DAILY_LOCK

    if reports is None:
        raise RepairRefused("no_reports_directory")
    with contextlib.ExitStack() as held:
        held.enter_context(_locked(reports / DAILY_LOCK, "daily_job_running"))
        for x in landings:
            held.enter_context(_locked(x / PUBLISHER_LOCK, "publisher_running"))
        batch = checked()
        run_dir = pipeline._run_dir(reports, run_id)
        _private(run_dir, "repair.csv", repair_bytes(lines))
        ref = write_batch(
            TABLES[lines[0].table],
            batch,
            landing_root=landing,
            run_id=run_id,
            producer=PRODUCER,
        )
        record = {
            "sha256": args.sha256,
            "table": lines[0].table,
            "rows": ref.rows,
            "lines": len(lines),
            "known_at": batch["known_at"][0].as_py().isoformat(),
            "batch_id": ref.batch_id,
            "run_id": run_id,
        }
        _private(run_dir, "record.json", _json(record))
    return f"landed table={lines[0].table} rows={ref.rows} lines={len(lines)} batch={ref.batch_id}"


def _verify(args: argparse.Namespace, run_id: str, reports: Path | None) -> tuple[str, int]:
    lines = read_repair(args.file, args.sha256)
    contract = TABLES[lines[0].table]
    with Store.open(StoreConfig.from_env()) as store:
        batches = _applied(store, args.sha256)
        wanted = _series_filter([x.source_code for x in lines], [x.source_symbol for x in lines])
        rows = by_key(_read(store, contract, wanted), contract.natural_key)
    held = sum(holds(line, rows) for line in lines)
    good = batches > 0 and held == len(lines)
    text = f"{'ok' if good else 'not in the store'} lines={held}/{len(lines)} batches={batches}"
    return text, EXIT_OK if good else EXIT_UNVERIFIED


def _draft(args: argparse.Namespace, run_id: str, reports: Path | None) -> tuple[str, int]:
    reports = _needed_reports(args)
    if checked_path(args.out).exists():
        raise RepairRefused("file_exists")
    orders = json.loads(refuse_git_checkout(args.orders).read_text(encoding="utf-8"))
    if not isinstance(orders, list) or not orders:
        raise RepairRefused("malformed_orders")
    named = [
        o
        for o in orders
        if isinstance(o, dict)
        and all(
            isinstance(o.get(k), str) for k in ("source_code", "source_symbol", "instrument_id")
        )
    ]
    with Store.open(StoreConfig.from_env()) as store:
        identifiers = _read(store, INSTRUMENT_IDENTIFIERS)
        prices, actions = PRICES.schema.empty_table(), CORPORATE_ACTIONS.schema.empty_table()
        if named:
            symbols = {o["source_symbol"] for o in named}
            for o in named:
                symbols.update(series_of([o["instrument_id"]], o["source_code"], identifiers))
            codes = [o["source_code"] for o in named]
            spun = [o["spun_off"] for o in named if isinstance(o.get("spun_off"), dict)]
            for x in spun:  # a malformed one is refused by ``draft``
                if isinstance(x.get("source_code"), str) and isinstance(
                    x.get("source_symbol"), str
                ):
                    codes.append(x["source_code"])
                    symbols.add(x["source_symbol"])
            wanted = _series_filter(codes, list(symbols))
            prices = _read(store, PRICES, wanted)
            actions = _read(store, CORPORATE_ACTIONS, wanted)
    result = draft(orders, prices, actions, identifiers)
    _private(pipeline._run_dir(reports, run_id), "draft.json", _json(result.evidence))
    if result.refused:
        codes = " ".join(f"{n}:{code}" for n, code in sorted(result.refused.items()))
        return f"refused orders={len(result.refused)}/{len(orders)} {codes}", EXIT_ERROR
    sha256 = write_repair(args.out, result.lines)
    looked = sum(
        x["reviewed"]
        for note in result.evidence
        for x in (*note.get("edges", ()), *note.get("right_inside", ()))
    )
    text = f"written orders={len(orders)} lines={len(result.lines)} reviewed={looked}"
    return f"{text} sha256={sha256}", EXIT_OK


def run(args: argparse.Namespace) -> int:
    name = f"repair {args.action}"
    run_id = pipeline.new_run_id("repair", datetime.now(UTC))
    reports = None
    try:
        reports = _reports(args)
        if args.action == "draft":
            text, code = _draft(args, run_id, reports)
        else:
            if not SHA256.fullmatch(args.sha256):
                raise RepairRefused("bad_sha256")
            run_id = f"{run_id}-{args.sha256}"
            if args.action == "apply":
                text, code = _apply(args, run_id, reports), EXIT_OK
            else:
                text, code = _verify(args, run_id, reports)
    except RepairRefused as exc:
        _save_refusals(reports, run_id, exc)
        print(f"{name}: refused: {exc} run={run_id}", file=sys.stderr)
        return EXIT_ERROR
    except Exception as exc:  # noqa: BLE001 - its message may name a file, a symbol or a value
        print(f"{name}: error: {type(exc).__name__} run={run_id}", file=sys.stderr)
        return EXIT_ERROR
    print(f"{name}: {text} run={run_id}")
    return code
