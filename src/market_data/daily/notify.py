"""The daily phone notification (ntfy): message building and a never-raising send.

The message goes through a public server, so it carries only counts, sessions and public tickers:
never an instrument id, a private token, a path or an exception message. The URL (it holds the
private topic) is never logged, returned or put in an exception.
"""

from __future__ import annotations

import re

import httpx

from market_data.daily.verdict import CELL_CLASSES, Verdict
from market_data.tokens import TOKEN_PREFIX

__all__ = ["ntfy_message", "send_ntfy"]

TIMEOUT_S = 10.0
_PRIVATE = re.compile(rf"^{re.escape(TOKEN_PREFIX)}[0-9a-f]{{8,}}$")


def ntfy_message(
    outcome: str, verdict: Verdict | None, error_type: str | None, max_names: int
) -> tuple[str, str, str]:
    """``(title, body, priority)``: ok -> min heartbeat, degraded -> high, error -> urgent."""
    title = f"market-data: {outcome}"
    if outcome == "error":
        return title, f"error: {error_type or 'unknown'}", "urgent"
    if outcome != "degraded" or verdict is None:
        return title, "ok", "min"
    counts = [
        f"{c} {verdict.counts[c]}" for c in CELL_CLASSES if c != "ok" and verdict.counts.get(c)
    ]
    lines = [", ".join(counts) or "degraded"]
    cells = list(
        zip(verdict.gaps["session"].to_pylist(), verdict.gaps["ticker"].to_pylist(), strict=True)
    )
    sessions = sorted({s for s, _ in cells if s is not None})
    if sessions:
        lines.append("sessions: " + ", ".join(s.isoformat() for s in sessions))
    seen: set[str] = set()
    names: list[str] = []
    for _, t in sorted((s, t) for s, t in cells if s is not None and t and not _PRIVATE.match(t)):
        if t not in seen:
            seen.add(t)
            names.append(t)
    shown = names[: max(max_names, 0)]
    if shown:
        lines.append(", ".join(shown))
    if len(names) > len(shown):
        lines.append(f"and {len(names) - len(shown)} more")
    return title, "\n".join(lines), "high"


def send_ntfy(
    url: str | None,
    title: str,
    body: str,
    priority: str,
    *,
    client: httpx.Client | None = None,
) -> str:
    """POST the message: ``sent``, ``off`` (no url), ``failed:<ExceptionType>`` or
    ``failed:http_<status>``. Never raises, never reveals the url."""
    if not url:
        return "off"
    owned = client is None
    try:
        http = client or httpx.Client(timeout=TIMEOUT_S)
        try:
            resp = http.post(
                url,
                content=body.encode("utf-8"),
                headers={"Title": title, "Priority": priority},
                timeout=TIMEOUT_S,
            )
        finally:
            if owned:
                http.close()
        if resp.is_success:
            return "sent"
        return f"failed:http_{resp.status_code}"
    except Exception as exc:  # noqa: BLE001 - a failed alert never changes the run
        return f"failed:{type(exc).__name__}"
