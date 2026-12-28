"""The daily phone notification (ntfy): message building and a never-raising send.

The message goes through a public server, so it carries only counts, sessions and public tickers:
never an instrument id, a private token, a path or an exception message. The URL (it holds the
private topic) is never logged, returned or put in an exception.
"""

from __future__ import annotations

from collections.abc import Sequence

import httpx

from market_data.daily.tokenguard import contains_token
from market_data.daily.verdict import CELL_CLASSES, UNRESOLVED, Verdict

__all__ = ["ntfy_message", "send_ntfy"]

TIMEOUT_S = 10.0
NAMED_FIRST = ("missing", "unmapped")  # cell classes whose tickers an alert names first


def ntfy_message(
    outcome: str,
    verdict: Verdict | None,
    error_type: str | None,
    max_names: int,
    lines: Sequence[str] = (),
) -> tuple[str, str, str]:
    """``(title, body, priority)``: ok -> min heartbeat, degraded -> high, error -> urgent.
    ``lines``: the price repairs in trouble and the index changes of the night, below the body
    whatever the outcome."""
    title, body, priority = _message(outcome, verdict, error_type, max_names)
    return title, "\n".join([body, *(line for line in lines if not contains_token(line))]), priority


def _message(
    outcome: str, verdict: Verdict | None, error_type: str | None, max_names: int
) -> tuple[str, str, str]:
    """The message of a night, its index changes apart.

    A degraded body: the non-ok counts (and the unresolved members), the sessions, up to
    ``max_names`` tickers (those of ``missing`` and ``unmapped`` cells only when there are any,
    else the other non-ok cells'), then the reasons."""
    title = f"market-data: {outcome}"
    if outcome == "error":
        return title, f"error: {error_type or 'unknown'}", "urgent"
    if outcome == "ok":
        return title, "ok", "min"
    if outcome != "degraded":
        return "market-data: unknown", "unexpected outcome", "urgent"
    if verdict is None:
        return title, "degraded", "high"
    counts = [
        f"{c} {verdict.counts[c]}" for c in CELL_CLASSES if c != "ok" and verdict.counts.get(c)
    ]
    if verdict.unresolved:
        counts.append(f"{UNRESOLVED} {verdict.unresolved}")
    lines = [", ".join(counts) or "degraded"]
    cells = list(
        zip(
            verdict.gaps["session"].to_pylist(),
            verdict.gaps["ticker"].to_pylist(),
            verdict.gaps["cls"].to_pylist(),
            strict=True,
        )
    )
    sessions = sorted({s for s, _, _ in cells if s is not None})
    if sessions:
        lines.append("sessions: " + ", ".join(s.isoformat() for s in sessions))
    named = [(s, t, c) for s, t, c in cells if s is not None and t and not contains_token(t)]
    # the unexplained cells' tickers first, and only those when there are any
    first = [(s, t) for s, t, c in named if c in NAMED_FIRST]
    seen: set[str] = set()
    names: list[str] = []
    for _, t in sorted(first or [(s, t) for s, t, _ in named]):
        if t not in seen:
            seen.add(t)
            names.append(t)
    shown = names[: max(max_names, 0)]
    if shown:
        lines.append(", ".join(shown))
    if len(names) > len(shown):
        lines.append(f"and {len(names) - len(shown)} more")
    if verdict.reasons:
        lines.append("reasons: " + ", ".join(verdict.reasons))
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
