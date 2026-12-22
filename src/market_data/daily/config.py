"""Every parameter of the daily job: one module, read from the environment, with defaults."""

from __future__ import annotations

import math
import os
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, fields
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from open_data_store.market.membership import DEFAULT_STALENESS_DAYS

from market_data.compositions.pages import INDEX_PAGES, SOURCE, IndexPages, user_agent_from_env
from market_data.compositions.step import FILL_DAYS

OFF = "off"  # ``MOF_DAILY_COMPOSITIONS``: the night reads no composition itself


class ConfigError(ValueError):
    """One or more environment variables are invalid (names and rules only, never values)."""


def _int(lo: int, hi: int | None = None) -> Callable[[str], int]:
    def parse(raw: str) -> int:
        v = int(raw.strip())
        if v < lo or (hi is not None and v > hi):
            raise ValueError
        return v

    return parse


def _float_gt0(raw: str) -> float:
    v = float(raw.strip())
    if not math.isfinite(v) or v <= 0:
        raise ValueError
    return v


def _words(raw: str) -> tuple[str, ...]:
    parts = tuple(raw.split())
    if not parts:
        raise ValueError
    return parts


def _words_or_empty(raw: str) -> tuple[str, ...]:
    return tuple(raw.split())


def _delay(raw: str) -> timedelta:
    return timedelta(minutes=_int(0)(raw))


UNIVERSE_PARTS = ("indices", "catalog", "all_mapped")


def _universe(raw: str) -> frozenset[str]:
    """Comma-separated parts of ``UNIVERSE_PARTS``; ``all_mapped`` only alone."""
    parts = frozenset(p.strip() for p in raw.split(",") if p.strip())
    if not parts or parts - set(UNIVERSE_PARTS) or ("all_mapped" in parts and len(parts) > 1):
        raise ValueError
    return parts


def _choice(*allowed: str) -> Callable[[str], str]:
    def parse(raw: str) -> str:
        v = raw.strip()
        if v not in allowed:
            raise ValueError
        return v

    return parse


def _path(raw: str) -> Path:
    if not raw.strip():
        raise ValueError
    return Path(raw.strip())


def _date(raw: str) -> date:
    day = date.fromisoformat(raw.strip())
    if day.isoformat() != raw.strip():  # "20150101", "2015-W01-4"
        raise ValueError
    return day


def _text(raw: str) -> str:
    if not raw.strip():
        raise ValueError
    return raw.strip()


# field name -> (env var, default raw string or None, parser, rule description)
_SPEC: dict[str, tuple[str, str | None, Callable[[str], Any], str]] = {
    "publication_delay": ("MOF_DAILY_PUBLICATION_DELAY_MIN", "360", _delay, "integer minutes >= 0"),
    "publication_grace_sessions": (
        "MOF_DAILY_PUBLICATION_GRACE_SESSIONS",
        "1",
        _int(0),
        "integer >= 0",
    ),
    "max_catchup_sessions": ("MOF_DAILY_MAX_CATCHUP_SESSIONS", "20", _int(1), "integer >= 1"),
    "actions_lookback_days": ("MOF_DAILY_ACTIONS_LOOKBACK_DAYS", "10", _int(0), "integer >= 0"),
    "actions_lookahead_days": ("MOF_DAILY_ACTIONS_LOOKAHEAD_DAYS", "30", _int(0), "integer >= 0"),
    "symbols_max_age_days": ("MOF_DAILY_SYMBOLS_MAX_AGE_DAYS", "7", _int(1), "integer >= 1"),
    "openfigi_max_jobs": ("MOF_DAILY_OPENFIGI_MAX_JOBS", "100", _int(0), "integer >= 0"),
    "max_batch_rows": ("MOF_DAILY_MAX_BATCH_ROWS", "500000", _int(1), "integer >= 1"),
    "gap_retry_sessions": ("MOF_DAILY_GAP_RETRY_SESSIONS", "10", _int(0), "integer >= 0"),
    "tiingo_max_symbols_per_run": ("MOF_DAILY_TIINGO_MAX_SYMBOLS", "25", _int(0), "integer >= 0"),
    "tiingo_monthly_reserve": (
        "MOF_DAILY_TIINGO_MONTHLY_RESERVE",
        "100",
        _int(0, 500),
        "integer in 0..500",
    ),
    "verdict_universe": (
        "MOF_DAILY_VERDICT_UNIVERSE",
        "indices,catalog",
        _universe,
        "comma-separated parts of indices, catalog (or all_mapped alone)",
    ),
    "verdict_catalogs": (
        "MOF_DAILY_VERDICT_CATALOGS",
        "mof_etf_v1",
        _words,
        "space-separated, non-empty",
    ),
    "verdict_indices": (
        "MOF_DAILY_VERDICT_INDICES",
        "SPX NDX",
        _words,
        "space-separated, non-empty",
    ),
    "price_precedence": (
        "MOF_DAILY_PRICE_PRECEDENCE",
        "",
        _words_or_empty,
        "space-separated source codes",
    ),
    "snapshot_precedence": (
        "MOF_DAILY_SNAPSHOT_PRECEDENCE",
        "",
        _words_or_empty,
        "space-separated source codes",
    ),
    "max_snapshot_age_days": (
        "MOF_DAILY_MAX_SNAPSHOT_AGE_DAYS",
        "35",
        _int(1, DEFAULT_STALENESS_DAYS - 1),
        f"integer in 1..{DEFAULT_STALENESS_DAYS - 1} (below the recipe's {DEFAULT_STALENESS_DAYS})",
    ),
    "jump_threshold": ("MOF_DAILY_JUMP_THRESHOLD", "0.5", _float_gt0, "finite number > 0"),
    "junction_max_gap": ("MOF_DAILY_JUNCTION_MAX_GAP", "0.25", _float_gt0, "finite number > 0"),
    "volume_junction_max_ratio": (
        "MOF_DAILY_VOLUME_JUNCTION_MAX_RATIO",
        "3.0",
        _float_gt0,
        "finite number > 0",
    ),
    "publish_lock_retries": ("MOF_DAILY_PUBLISH_LOCK_RETRIES", "6", _int(0), "integer >= 0"),
    "publish_lock_wait_s": (
        "MOF_DAILY_PUBLISH_LOCK_WAIT_S",
        "300",
        _float_gt0,
        "finite number > 0",
    ),
    "dump_retention_days": ("MOF_DAILY_DUMP_RETENTION_DAYS", "30", _int(1), "integer >= 1"),
    "ntfy_max_names": ("MOF_DAILY_NTFY_MAX_NAMES", "5", _int(0), "integer >= 0"),
    "compositions": (
        "MOF_DAILY_COMPOSITIONS",
        OFF,
        _choice(OFF, SOURCE),
        f"{OFF} or {SOURCE}",
    ),
    "compositions_conflict_sessions": (
        "MOF_COMPOSITIONS_CONFLICT_SESSIONS",
        "5",
        _int(0),
        "integer >= 0",
    ),
    # read by ``market-data compositions`` too (``composition_settings``)
    "compositions_since": ("MOF_COMPOSITIONS_SINCE", "2015-01-01", _date, "a date, YYYY-MM-DD"),
    "compositions_lag_sessions": ("MOF_COMPOSITIONS_LAG_SESSIONS", "5", _int(0), "integer >= 0"),
    "compositions_refresh_days": (
        "MOF_COMPOSITIONS_REFRESH_DAYS",
        "7",
        _int(1, FILL_DAYS),
        f"integer in 1..{FILL_DAYS}",
    ),
    "compositions_corrections": ("MOF_COMPOSITIONS_CORRECTIONS", None, _path, "non-empty path"),
    "exceptions_path": ("MOF_MARKET_EXCEPTIONS", None, _path, "non-empty path"),
    "ntfy_url": ("NTFY_URL", None, _text, "non-empty text"),
}


@dataclass(frozen=True)
class DailyConfig:
    publication_delay: timedelta
    publication_grace_sessions: int
    max_catchup_sessions: int
    actions_lookback_days: int
    actions_lookahead_days: int
    symbols_max_age_days: int
    openfigi_max_jobs: int
    max_batch_rows: int
    gap_retry_sessions: int
    tiingo_max_symbols_per_run: int
    tiingo_monthly_reserve: int
    verdict_universe: frozenset[str]
    verdict_catalogs: tuple[str, ...]
    verdict_indices: tuple[str, ...]
    # Empty tuple (default) means: derive at run time from the declarations, file sources first
    # then the adapters in MOF_MARKET_ADAPTERS order. The run task resolves it and makes it
    # explicit before any read. A non-empty env value (space-separated codes) overrides.
    price_precedence: tuple[str, ...]
    snapshot_precedence: tuple[str, ...]
    max_snapshot_age_days: int
    jump_threshold: float
    junction_max_gap: float
    volume_junction_max_ratio: float
    publish_lock_retries: int
    publish_lock_wait_s: float
    dump_retention_days: int
    ntfy_max_names: int
    compositions: str  # OFF, or the source the night reads the index members from
    compositions_conflict_sessions: int
    compositions_since: date  # first date of a first build
    compositions_lag_sessions: int
    compositions_refresh_days: int
    compositions_corrections: Path | None
    exceptions_path: Path | None
    ntfy_url: str | None = field(repr=False)

    def __repr__(self) -> str:
        parts = []
        for f in fields(self):
            if f.name == "ntfy_url":
                shown = "<set>" if self.ntfy_url else "<unset>"
            else:
                shown = repr(getattr(self, f.name))
            parts.append(f"{f.name}={shown}")
        return f"DailyConfig({', '.join(parts)})"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> DailyConfig:
        source = os.environ if env is None else env
        values, errors = _read(source, _SPEC)
        if errors:
            raise ConfigError("invalid daily-job configuration: " + "; ".join(errors))
        config = cls(**values)
        errors = config.composition_errors()
        if config.compositions != OFF:
            try:
                user_agent_from_env(source)
            except ValueError as exc:  # names the variable, never its value
                errors.append(str(exc))
        if errors:
            raise ConfigError("invalid daily-job configuration: " + "; ".join(errors))
        return config

    def composition_rules(self) -> list[IndexPages]:
        """The checked indices whose members Wikipedia gives."""
        return [INDEX_PAGES[code] for code in self.verdict_indices if code in INDEX_PAGES]

    def composition_errors(self) -> list[str]:
        """Settings that make no sense together: the compositions would be read, and used by
        nothing. Empty while they are not read."""
        if self.compositions == OFF:
            return []
        errors = []
        if self.snapshot_precedence and SOURCE not in self.snapshot_precedence:
            errors.append(
                f"MOF_DAILY_SNAPSHOT_PRECEDENCE: must include {SOURCE} (last) while "
                f"MOF_DAILY_COMPOSITIONS is {SOURCE}, else its compositions are ignored"
            )
        if not self.composition_rules():
            errors.append(
                f"MOF_DAILY_COMPOSITIONS: {SOURCE} gives {' and '.join(INDEX_PAGES)}, and "
                "MOF_DAILY_VERDICT_INDICES has neither"
            )
        return errors


def _read(source: Mapping[str, str], names: Iterable[str]) -> tuple[dict[str, Any], list[str]]:
    """The settings ``names`` of ``_SPEC`` from ``source``, and what is wrong with the others."""
    values: dict[str, Any] = {}
    errors: list[str] = []
    for name in names:
        var, default, parse, rule = _SPEC[name]
        raw = source.get(var)
        if raw is None or (default is None and not raw.strip()):
            raw = default
        if raw is None:
            values[name] = None
            continue
        try:
            values[name] = parse(raw)
        except (ValueError, OverflowError):
            errors.append(f"{var}: must be {rule}")
    return values, errors


def composition_settings(env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """The settings the command ``compositions`` shares with the night, without the prefix of their
    names here: ``since``, ``lag_sessions``, ``refresh_days`` and ``corrections`` (a path)."""
    names = ("since", "lag_sessions", "refresh_days", "corrections")
    source = os.environ if env is None else env
    values, errors = _read(source, [f"compositions_{name}" for name in names])
    if errors:
        raise ConfigError("invalid compositions configuration: " + "; ".join(errors))
    return {name.removeprefix("compositions_"): value for name, value in values.items()}
