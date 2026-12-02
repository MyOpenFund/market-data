"""``market-data daily --check``: the deploy preflight (spec §6.7)."""

from __future__ import annotations

import csv
import os
import shutil
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

from market_data.adapters import massive as _massive_module
from market_data.adapters import tiingo as _tiingo_module
from market_data.daily import _steps
from market_data.daily._steps import PreconditionError
from market_data.daily.config import DailyConfig
from market_data.daily.exceptions import ExceptionsFileError, load_exceptions

if TYPE_CHECKING:
    from market_data.daily.run import DailyDeps


def _writable(path: Path) -> bool:
    try:
        path.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=path, prefix=".daily-check-"):
            pass
        return True
    except OSError:
        return False


def _hard_links(path: Path) -> bool:
    try:
        path.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=path, prefix=".daily-check-") as tmp:
            src = Path(tmp) / "a"
            src.write_bytes(b"x")
            os.link(src, Path(tmp) / "b")
        return True
    except OSError:
        return False


def check(config: DailyConfig, deps: DailyDeps, env: Mapping[str, str] | None = None) -> list[str]:
    """The deploy preflight (spec §6.7): the problems found, never a value (keys by name only,
    directories by role, the catalogue by error type); empty means it passes."""
    source = os.environ if env is None else env
    problems: list[str] = []
    for role, path in (
        ("reports directory", deps.reports),
        ("backups directory", deps.backups),
        ("archive directory", deps.archive.root),
        ("quota state directory", deps.state_dir),
    ):
        if path is not None and not _writable(Path(path)):
            problems.append(f"{role}: not writable")
    if not _hard_links(deps.archive.root):
        problems.append("archive directory: hard links not supported")
    for var in (_massive_module.API_KEY_ENV, _tiingo_module.API_KEY_ENV):
        if not source.get(var, "").strip():
            problems.append(f"{var}: not set")
    if deps.store_config.catalog.startswith("postgres:") and shutil.which("pg_dump") is None:
        problems.append("pg_dump: not on PATH")
    adapter = deps.massive()
    try:
        code = adapter.source_code
    finally:
        closer = getattr(adapter, "close", None)
        if callable(closer):
            closer()
    try:
        view = _steps.read_store(deps.store_config, deps.now())
    except Exception as exc:  # noqa: BLE001 - the type only: a message may hold the catalogue
        problems.append(f"catalogue: unreachable ({type(exc).__name__})")
    else:
        try:
            _steps.check_preconditions(view, code)
        except PreconditionError as exc:
            problems.append(f"preconditions: {exc}")
    try:
        load_exceptions(config.exceptions_path)
    except ExceptionsFileError as exc:
        problems += [f"exceptions file: {p}" for p in exc.problems]
    except (OSError, csv.Error, UnicodeError) as exc:
        problems.append(f"exceptions file: unreadable ({type(exc).__name__})")
    return problems
