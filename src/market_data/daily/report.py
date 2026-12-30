"""The daily run report: a validated, complete JSON and a short Markdown summary.

The report lands on the private reports directory but is still kept free of private tokens: any
string (key or value, at any depth) shaped like a private-symbol token refuses the write. Errors
name the offending key, never its value.
"""

from __future__ import annotations

import json
import math
import os
import re
import tempfile
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Any

from market_data.compositions.pages import _SYMBOL
from market_data.daily.tokenguard import contains_token

__all__ = ["validate_daily_report", "write_daily_report"]

MD_MAX_GAPS = 50
_RUN_ID = re.compile(r"[0-9A-Za-z_.-]+")
_NTFY = re.compile(r"sent|off|failed:[A-Za-z_][A-Za-z0-9_]*")
_OUTCOMES = ("ok", "degraded", "error")
_GAP_KEYS = ("instrument_id", "session", "cls", "ticker")
_ISSUE_KEYS = ("instrument_id", "session", "issue", "ticker")
_RUN_KEYS = ("seconds", "peak_rss_mib")
_PRECEDENCE_KEYS = ("prices", "snapshots")
# An entry or exit of an index, with its date when it is not the last session's: a public ticker
_INDEX_CHANGE = re.compile(rf"[+-]{_SYMBOL.pattern}( \d{{4}}-\d{{2}}-\d{{2}})?")


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _iso(v: Any) -> bool:
    if not isinstance(v, str):
        return False
    try:
        return date.fromisoformat(v).isoformat() == v
    except ValueError:
        return False


def _str_list(v: Any) -> bool:
    return isinstance(v, list) and all(isinstance(x, str) for x in v)


def _int_map(v: Any) -> bool:
    return isinstance(v, dict) and all(isinstance(k, str) and _is_int(n) for k, n in v.items())


def _precedence(v: Any) -> bool:
    return (
        isinstance(v, dict)
        and set(v) == set(_PRECEDENCE_KEYS)
        and all(_str_list(x) for x in v.values())
    )


def _gap(g: Any) -> bool:
    return (
        isinstance(g, dict)
        and set(g) == set(_GAP_KEYS)
        and isinstance(g["instrument_id"], str)
        and _iso(g["session"])
        and isinstance(g["cls"], str)
        and (g["ticker"] is None or isinstance(g["ticker"], str))
    )


def _issue(i: Any) -> bool:
    return (
        isinstance(i, dict)
        and set(i) == set(_ISSUE_KEYS)
        and isinstance(i["instrument_id"], str)
        and _iso(i["session"])
        and isinstance(i["issue"], str)
        and i["issue"].isidentifier()
        and (i["ticker"] is None or isinstance(i["ticker"], str))
    )


def _counts_by_session(v: Any) -> bool:
    return isinstance(v, dict) and all(_iso(k) and _int_map(c) for k, c in v.items())


def _index_changes(v: Any) -> bool:
    return isinstance(v, dict) and all(
        isinstance(k, str) and _str_list(x) and all(_INDEX_CHANGE.fullmatch(c) for c in x)
        for k, x in v.items()
    )


def _count(v: Any) -> bool:
    return _is_int(v) and v >= 0


def _run(v: Any) -> bool:
    if not isinstance(v, dict) or set(v) != set(_RUN_KEYS):
        return False
    seconds = v["seconds"]
    return (
        isinstance(seconds, (int, float))
        and not isinstance(seconds, bool)
        and math.isfinite(seconds)
        and seconds >= 0
        and _count(v["peak_rss_mib"])
    )


def _repairs(v: Any) -> bool:
    """Empty, or what the check of the price repairs found (names: starts of file hashes);
    ``failed``, an exception's type, only when the check itself failed."""
    if v == {}:
        return True
    if not isinstance(v, dict) or set(v) - {"failed"} != {"checked", "overwritten", "unread"}:
        return False
    return (
        _count(v["checked"])
        and _int_map(v["overwritten"])
        and _str_list(v["unread"])
        and ("failed" not in v or (isinstance(v["failed"], str) and v["failed"].isidentifier()))
    )


_CHECKS: dict[str, Any] = {
    "outcome": lambda v: v in _OUTCOMES,
    "reasons": _str_list,
    "sessions_done": lambda v: isinstance(v, list) and all(_iso(x) for x in v),
    "calls": _int_map,
    "compositions": lambda v: (
        isinstance(v, dict) and all(isinstance(k, str) and _iso(d) for k, d in v.items())
    ),
    "counts": _int_map,
    "gaps": lambda v: isinstance(v, list) and all(_gap(g) for g in v),
    "to_recheck": _is_int,
    "foreign_pending": _is_int,
    "publish": _int_map,
    "ntfy": lambda v: isinstance(v, str) and _NTFY.fullmatch(v) is not None,
    "precedence": _precedence,  # the explicit orders every read of the run used
    "fallback": _int_map,  # the fallback source's plan: requested, skipped_budget, ...
    "notes": lambda v: _str_list(v) and all(x.isidentifier() for x in v),  # never degrading
    "steps": _str_list,  # one summary line per pipeline step (counts, never a label)
    "error": lambda v: v is None or (isinstance(v, str) and v.isidentifier()),
    "issues": lambda v: isinstance(v, list) and all(_issue(i) for i in v),  # member cells only
    "counts_by_session": _counts_by_session,  # ISO session -> class -> cells
    "members_unresolved": _count,  # (unresolved member symbol, checked session) pairs
    "run": _run,  # wall-clock seconds and the process's peak RSS
    # index -> what its two Wikipedia pages gave, and its entries and exits (empty: step off)
    "composition_status": lambda v: (
        isinstance(v, dict)
        and all(
            isinstance(k, str) and isinstance(s, str) and s.isidentifier() for k, s in v.items()
        )
    ),
    "composition_changes": _index_changes,
    "repairs": _repairs,  # empty when the run did not reach the check
}
# not in the older reports
_OPTIONAL = ("composition_status", "composition_changes", "repairs")


def _has_token(v: Any) -> bool:
    if isinstance(v, str):
        return contains_token(v)
    if isinstance(v, Mapping):
        return any(_has_token(k) or _has_token(x) for k, x in v.items())
    if isinstance(v, (list, tuple)):
        return any(_has_token(x) for x in v)
    return False


def _validate(data: Mapping[str, Any]) -> None:
    for key in data:
        if not isinstance(key, str) or contains_token(key):
            raise ValueError("report: unknown key (redacted)")
        if key not in _CHECKS:
            raise ValueError(f"report: unknown key {key!r}")
    for key, check in _CHECKS.items():
        if key not in data:
            if key in _OPTIONAL:
                continue
            raise ValueError(f"report: missing key {key!r}")
        if not check(data[key]):
            raise ValueError(f"report: invalid value for key {key!r}")
        if _has_token(data[key]):
            raise ValueError(f"report: private token in key {key!r}")


def validate_daily_report(data: Mapping[str, Any]) -> None:
    """Raise ``ValueError`` (naming a key, never a value) unless ``data`` is a valid report."""
    _validate(data)


def _write_atomic(path: Path, text: str) -> None:
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _markdown(run_id: str, d: Mapping[str, Any]) -> str:
    lines = [f"# Daily run {run_id}", "", f"- Outcome: **{d['outcome']}**"]
    lines.append(f"- Reasons: {', '.join(d['reasons']) or 'none'}")
    lines.append(f"- Sessions: {', '.join(d['sessions_done']) or 'none'}")
    lines.append(f"- To recheck: {d['to_recheck']}; foreign pending: {d['foreign_pending']}")
    lines.append(f"- ntfy: {d['ntfy']}")
    lines.append(f"- Members unresolved: {d['members_unresolved']}")
    lines.append(f"- Run: {d['run']['seconds']} s, peak RSS {d['run']['peak_rss_mib']} MiB")
    lines.append(f"- Price precedence: {' '.join(d['precedence']['prices']) or 'none'}")
    if d.get("composition_status"):
        changes = d.get("composition_changes", {})
        said = [" ".join([i, s, *changes.get(i, ())]) for i, s in d["composition_status"].items()]
        lines.append(f"- Compositions: {'; '.join(said)}")
    repairs = d.get("repairs")
    if repairs and "failed" in repairs:  # the counts say nothing then
        lines.append(f"- Price repairs: not checked, the check failed: {repairs['failed']}")
    elif repairs:
        lost = [f"{name} ({n} value(s))" for name, n in repairs["overwritten"].items()]
        said = [f"{repairs['checked']} checked", f"overwritten: {', '.join(lost) or 'none'}"]
        if repairs["unread"]:
            said.append(f"file not readable: {', '.join(repairs['unread'])}")
        lines.append(f"- Price repairs: {'; '.join(said)}")
    if d["notes"]:
        lines.append(f"- Notes: {', '.join(d['notes'])}")
    if d["error"]:
        lines.append(f"- Error: {d['error']}")
    lines += ["", "| Class | Cells |", "| --- | ---: |"]
    lines += [f"| {c} | {n} |" for c, n in d["counts"].items()]
    gaps = d["gaps"]
    if gaps:
        lines += ["", "## Gaps", "", "| Session | Class | Ticker |", "| --- | --- | --- |"]
        lines += [
            f"| {g['session']} | {g['cls']} | {g['ticker'] or ''} |" for g in gaps[:MD_MAX_GAPS]
        ]
        if len(gaps) > MD_MAX_GAPS:
            lines += ["", f"and {len(gaps) - MD_MAX_GAPS} more (see the JSON report)"]
    issues = d["issues"]
    if issues:
        lines += ["", "## Issues", "", "| Session | Issue | Ticker |", "| --- | --- | --- |"]
        lines += [
            f"| {i['session']} | {i['issue']} | {i['ticker'] or ''} |" for i in issues[:MD_MAX_GAPS]
        ]
        if len(issues) > MD_MAX_GAPS:
            lines += ["", f"and {len(issues) - MD_MAX_GAPS} more (see the JSON report)"]
    return "\n".join(lines) + "\n"


def write_daily_report(reports: Path, run_id: str, data: Mapping[str, Any]) -> tuple[Path, Path]:
    """Validate ``data`` then write ``daily-<run_id>-report.json`` and ``.md`` (atomic)."""
    if not _RUN_ID.fullmatch(run_id) or ".." in run_id:
        raise ValueError("report: invalid run_id")
    _validate(data)
    reports.mkdir(parents=True, exist_ok=True)
    js = reports / f"daily-{run_id}-report.json"
    md = reports / f"daily-{run_id}-report.md"
    _write_atomic(js, json.dumps(dict(data), indent=2, sort_keys=True) + "\n")
    _write_atomic(md, _markdown(run_id, data))
    return js, md
