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
from market_data.compositions.pages import user_agent_from_env
from market_data.daily import _steps, compositions
from market_data.daily._steps import PreconditionError
from market_data.daily.config import OFF, ConfigError, DailyConfig
from market_data.daily.exceptions import ExceptionsFileError, load_exceptions
from market_data.resolve.mapping import MANUAL_MAPPING_ENV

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


def _composition_problems(
    config: DailyConfig, deps: DailyDeps, source: Mapping[str, str]
) -> list[str]:
    """What would refuse the night's composition step (nothing is asked of Wikipedia)."""
    problems = config.composition_errors()
    try:
        user_agent_from_env(source)
    except ValueError as exc:  # names the variable, never its value
        problems.append(str(exc))
    try:
        compositions.corrections(config)
    except ConfigError as exc:
        problems.append(str(exc))
    try:
        missing = compositions.unapproved(deps.store_config)
    except Exception:  # noqa: BLE001 - said already: the catalogue is unreachable
        missing = []
    if missing:
        problems.append(
            f"compositions: contracts not approved in the catalogue: {', '.join(missing)}"
        )
    return problems


def check(
    config: DailyConfig,
    deps: DailyDeps,
    env: Mapping[str, str] | None = None,
    *,
    notes: list[str] | None = None,
) -> list[str]:
    """The deploy preflight (spec §6.7): the problems found, never a value (keys by name only,
    directories by role, the catalogue and the adapter by error type); empty means it passes.
    ``notes`` (when given) receives information that never fails the check: market contracts
    whose installed fingerprint differs from the approved one (the publisher decides), an
    unset manual mapping (optional) and an unset ``NTFY_URL`` (optional: every run is silent)."""
    source = os.environ if env is None else env
    notes = [] if notes is None else notes
    problems: list[str] = []
    for role, path in (
        ("reports directory", deps.reports),
        ("backups directory", deps.backups),
        ("landing directory", deps.store_config.landing),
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
    if not config.ntfy_url:  # optional, but without it every run, error or not, is silent
        notes.append("NTFY_URL not set (every run is silent)")
    if deps.store_config.catalog.startswith("postgres:") and shutil.which("pg_dump") is None:
        problems.append("pg_dump: not on PATH")
    if deps.manual_mapping is None:
        notes.append(f"{MANUAL_MAPPING_ENV} not set (optional; the nightly map runs without it)")
    code = None
    try:
        adapter = deps.massive()
        try:
            code = adapter.source_code
        finally:
            closer = getattr(adapter, "close", None)
            if callable(closer):
                closer()
    except Exception as exc:  # noqa: BLE001 - the type only
        problems.append(f"daily-source adapter: unavailable ({type(exc).__name__})")
    view = None
    try:
        now = deps.now()
        window = _steps.read_window(config, now)
    except Exception as exc:  # noqa: BLE001 - the type only
        problems.append(f"clock: unusable ({type(exc).__name__})")
    else:
        try:
            view = _steps.read_store(deps.store_config, now, window, config.verdict_indices)
        except Exception as exc:  # noqa: BLE001 - the type only: a message may hold the catalogue
            problems.append(f"catalogue: unreachable ({type(exc).__name__})")
    if view is not None:
        if view.fingerprints.differs:
            notes.append(
                "contract fingerprints differ from the approved ones (the publisher decides): "
                + ", ".join(view.fingerprints.differs)
            )
        if code is not None:
            try:
                _steps.check_preconditions(view, code)
            except PreconditionError as exc:
                problems.append(f"preconditions: {exc}")
    if config.compositions != OFF:
        problems += _composition_problems(config, deps, source)
    try:
        load_exceptions(config.exceptions_path)
    except ExceptionsFileError as exc:
        problems += [f"exceptions file: {p}" for p in exc.problems]
    except (OSError, csv.Error, UnicodeError) as exc:
        problems.append(f"exceptions file: unreadable ({type(exc).__name__})")
    return problems
