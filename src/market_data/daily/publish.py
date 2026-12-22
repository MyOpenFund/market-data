"""Publication step of the daily job: market tables only, a catalogue dump first, lock retries.

The job publishes only the landing tables it owns (``MARKET_TABLES``); batches of other tables stay
pending (``left_pending``). The catalogue is dumped once per run before the first publish. A
password is passed to ``pg_dump`` through the child environment only: it never reaches an argv, a
log line or an error message, and neither does the catalogue string.
"""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

from open_data_store.config import StoreConfig
from open_data_store.contracts.base import Contract
from open_data_store.contracts.standard.market import (
    CORPORATE_ACTIONS,
    FETCH_LOG,
    INSTRUMENT_IDENTIFIERS,
    PRICES,
)
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.publisher import PublishReport, publish_pending
from open_data_store.reader import Store

MARKET_CONTRACTS = (PRICES, CORPORATE_ACTIONS, INSTRUMENT_IDENTIFIERS, FETCH_LOG, SOURCES)
MARKET_TABLES: tuple[str, ...] = tuple(c.table_name for c in MARKET_CONTRACTS)

DUMP_PREFIX = "market-daily-"
DUMP_SUFFIX = ".dump"
_STAMP = "%Y%m%dT%H%M%SZ"
LOCK_BUSY = "another publisher is running on this landing zone"


class DumpError(RuntimeError):
    """The catalogue dump failed (exception type or exit code only, never a secret)."""


class PublishError(RuntimeError):
    """The publication did not complete cleanly (counts only, never batch content).

    `report` is the publisher's report when there was one, so a caller reads counts from it.
    """

    def __init__(self, message: str, report: PublishReport | None = None) -> None:
        super().__init__(message)
        self.report = report


@dataclass
class FingerprintCheck:
    """Market contracts against the approvals in the catalogue.

    unapproved: no approved row at all for the contract's (name, major); it cannot publish
        (blocking at preflight).
    differs: the major is approved but the installed fingerprint matches no approved row;
        informational, the publisher's auto-minor or quarantine decides (a quarantine already
        makes `publish_market` raise).
    """

    unapproved: list[str] = field(default_factory=list)
    differs: list[str] = field(default_factory=list)


Runner = Callable[[list[str], Mapping[str, str]], int]


def _run_subprocess(argv: list[str], env: Mapping[str, str]) -> int:
    """Run `argv` with `env` added to the process environment; return the exit code."""
    return subprocess.run(  # noqa: S603 — fixed argv, no shell
        argv,
        env={**os.environ, **env},
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=False,
    ).returncode


class _CatalogueSyntax(Exception):
    pass


def _postgres_params(catalog: str) -> dict[str, str] | None:
    """Key/value parameters of a ``postgres:`` catalogue, or None for a file catalogue."""
    if not catalog.startswith("postgres:"):
        return None
    params: dict[str, str] = {}
    try:
        for part in shlex.split(catalog[len("postgres:") :]):
            key, sep, value = part.partition("=")
            if sep:
                params[key] = value
    except ValueError:
        raise _CatalogueSyntax from None
    return params


def _utc(now: datetime) -> datetime:
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return now.astimezone(UTC)


def dump_catalog(
    cfg: StoreConfig, backups: Path, now: datetime, *, run: Runner = _run_subprocess
) -> Path:
    """Dump the catalogue to ``backups/market-daily-<stamp>.dump`` (via ``.part``, then rename).

    Failures raise `DumpError` carrying an exit code or exception type only."""
    backups = Path(backups)
    dest = backups / f"{DUMP_PREFIX}{_utc(now).strftime(_STAMP)}{DUMP_SUFFIX}"
    part = dest.with_name(dest.name + ".part")
    failure: str | None = None
    try:
        backups.mkdir(parents=True, exist_ok=True)
        params = _postgres_params(cfg.catalog)
        if params is None:
            shutil.copyfile(cfg.catalog, part)
        elif not params.get("dbname"):
            failure = "postgres catalogue without dbname"
        else:
            argv = ["pg_dump", "-Fc", "-w"]
            if params.get("host"):
                argv += ["-h", params["host"]]
            if params.get("port"):
                argv += ["-p", params["port"]]
            if params.get("user"):
                argv += ["-U", params["user"]]
            argv += ["-d", params["dbname"], "-f", str(part)]
            env = {"PGPASSWORD": params["password"]} if params.get("password") else {}
            code = run(argv, env)
            if code != 0:
                failure = f"pg_dump exit code {code}"
            elif not part.exists():
                failure = "pg_dump wrote no file"
        if failure is None:
            part.replace(dest)
    except _CatalogueSyntax:
        failure = "unparseable postgres catalogue"
    except Exception as exc:  # noqa: BLE001 — report the type only: messages may hold secrets
        failure = f"dump failed: {type(exc).__name__}"
    if failure is not None:
        try:
            part.unlink(missing_ok=True)
        except OSError:  # backups is no directory: there is no .part to remove
            pass
        raise DumpError(failure)
    return dest


def prune_dumps(backups: Path, retention_days: int, now: datetime) -> list[Path]:
    """Remove ``market-daily-*.dump`` files older than the retention (by the stamp in the name)."""
    removed: list[Path] = []
    limit = _utc(now) - timedelta(days=retention_days)
    for path in sorted(Path(backups).glob(f"{DUMP_PREFIX}*{DUMP_SUFFIX}")):
        stamp = path.name[len(DUMP_PREFIX) : -len(DUMP_SUFFIX)]
        try:
            taken = datetime.strptime(stamp, _STAMP).replace(tzinfo=UTC)
        except ValueError:
            continue
        if taken < limit:
            path.unlink()
            removed.append(path)
    return removed


def publish_market(
    cfg: StoreConfig,
    *,
    retries: int,
    wait_s: float,
    sleep: Callable[[float], None] = time.sleep,
    tables: Sequence[str] | None = None,
) -> PublishReport:
    """Publish the market tables (``tables``: those of the run, ``MARKET_TABLES`` when None),
    waiting out a busy publisher lock; raise on anything but clean."""
    attempt = 0
    while True:
        rep = publish_pending(cfg, tables=MARKET_TABLES if tables is None else tables)
        if rep.fatal != LOCK_BUSY:
            break
        if attempt >= retries:
            raise PublishError(f"publisher lock still busy after {retries} retries", rep)
        attempt += 1
        sleep(wait_s)
    if rep.fatal:
        raise PublishError(f"publication failed: fatal ({rep.fatal.split(':', 1)[0]})", rep)
    if rep.errors or rep.quarantined:
        raise PublishError(
            f"publication incomplete: {len(rep.errors)} errors, "
            f"{len(rep.quarantined)} quarantined, {len(rep.published)} published",
            rep,
        )
    return rep


def fingerprint_mismatches(
    store: Store, contracts: Sequence[Contract] | None = None
) -> FingerprintCheck:
    """Compare the installed market contracts (``MARKET_CONTRACTS`` when None) with the approvals
    in the catalogue (read-only).

    `unapproved` lists contracts with no approved row for their (name, major): they cannot
    publish. `differs` lists approved majors whose installed fingerprint matches no approved row:
    informational, since the publisher's auto-minor or quarantine decides.
    """
    rows = (
        store.con.cursor()
        .execute("SELECT name, major, fingerprint FROM lake.ref.contracts")
        .fetchall()
    )
    approved: dict[tuple[str, int], set[str]] = {}
    for name, major, fp in rows:
        approved.setdefault((name, major), set()).add(fp)
    out = FingerprintCheck()
    for c in MARKET_CONTRACTS if contracts is None else contracts:
        fps = approved.get((c.name, c.major))
        if not fps:
            out.unapproved.append(c.table_name)
        elif c.fingerprint() not in fps:
            out.differs.append(c.table_name)
    return out
