"""ntfy message building and sending (synthetic; no network)."""

from __future__ import annotations

from datetime import date

import httpx
import pyarrow as pa

from market_data.daily.notify import ntfy_message, send_ntfy
from market_data.daily.verdict import CELL_CLASSES, CELLS_SCHEMA, Verdict

URL = "https://ntfy.invalid/topic"


def _verdict(rows: list[tuple[str, date, str, str | None]]) -> Verdict:
    gaps = pa.Table.from_pylist(
        [dict(zip(("instrument_id", "session", "cls", "ticker"), r, strict=True)) for r in rows],
        schema=CELLS_SCHEMA,
    )
    counts = {c: 0 for c in CELL_CLASSES}
    for r in rows:
        counts[r[2]] += 1
    counts["ok"] = 40
    return Verdict("degraded", ("missing",), counts, gaps, 0)


def test_degraded_message_caps_names() -> None:
    rows = [
        (f"iid{i}", date(2026, 1, 5) if i % 2 else date(2026, 1, 6), "missing", f"TK{i}")
        for i in range(8)
    ]
    title, body, prio = ntfy_message("degraded", _verdict(rows), None, 5)
    assert (title, prio) == ("market-data: degraded", "high")
    lines = body.splitlines()
    assert lines[0] == "missing 8"
    assert "2026-01-05" in body and "2026-01-06" in body
    assert body.count("TK") == 5
    assert "and 3 more" in body
    assert "iid" not in body
    # session then ticker order
    assert body.index("TK1") < body.index("TK0")


def test_degraded_hides_private_tokens_and_dedups() -> None:
    rows = [
        ("a", date(2026, 1, 5), "unmapped", "t_0123456789abcdef0123"),
        ("b", date(2026, 1, 5), "missing", "AAA"),
        ("c", date(2026, 1, 6), "missing", "AAA"),
        ("d", date(2026, 1, 6), "missing", None),
    ]
    _, body, _ = ntfy_message("degraded", _verdict(rows), None, 5)
    assert "t_0123" not in body
    assert body.count("AAA") == 1
    assert "more" not in body


def test_ok_is_min_heartbeat() -> None:
    title, body, prio = ntfy_message("ok", None, None, 5)
    assert (title, prio) == ("market-data: ok", "min")
    assert body


def test_error_message_type_only() -> None:
    err = OSError("cannot open /nas/private/secret.parquet")
    title, body, prio = ntfy_message("error", None, type(err).__name__, 5)
    assert (title, prio) == ("market-data: error", "urgent")
    assert body == "error: OSError"
    assert "/nas" not in body


def test_send_ntfy_success_request_shape() -> None:
    seen: list[httpx.Request] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(req)
        return httpx.Response(200)

    with httpx.Client(transport=httpx.MockTransport(handler)) as c:
        assert send_ntfy(URL, "t", "body", "high", client=c) == "sent"
    req = seen[0]
    assert req.method == "POST" and req.content == b"body"
    assert req.headers["Title"] == "t" and req.headers["Priority"] == "high"


def test_send_ntfy_failure_does_not_raise() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom " + URL)

    with httpx.Client(transport=httpx.MockTransport(handler)) as c:
        out = send_ntfy(URL, "t", "b", "min", client=c)
    assert out == "failed:ConnectError"
    assert "invalid" not in out


def test_send_ntfy_http_error() -> None:
    with httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(503))) as c:
        assert send_ntfy(URL, "t", "b", "min", client=c) == "failed:http_503"


def test_no_url_off() -> None:
    assert send_ntfy(None, "t", "b", "min") == "off"
    assert send_ntfy("", "t", "b", "min") == "off"


def test_fail_closed_priorities() -> None:
    assert ntfy_message("degraded", None, None, 5) == ("market-data: degraded", "degraded", "high")
    for bad in ("weird", "", "OK"):
        title, body, prio = ntfy_message(bad, None, None, 5)
        assert prio == "urgent"
        assert not bad or bad not in title + body


def test_degraded_reasons_and_embedded_token_dropped() -> None:
    rows = [
        ("a", date(2026, 1, 5), "missing", "x,t_0123456789abcdef0123"),
        ("b", date(2026, 1, 5), "missing", "ok1"),
    ]
    _, body, _ = ntfy_message("degraded", _verdict(rows), None, 5)
    assert "t_0123" not in body and "ok1" in body
    assert body.splitlines()[-1] == "reasons: missing"


def test_owned_client_uses_10s_timeout(monkeypatch) -> None:
    import market_data.daily.notify as mod

    seen: dict[str, object] = {}
    real = httpx.Client

    def factory(**kw: object) -> httpx.Client:
        seen.update(kw)
        return real(transport=httpx.MockTransport(lambda r: httpx.Response(204)))

    monkeypatch.setattr(mod.httpx, "Client", factory)
    assert send_ntfy(URL, "t", "b", "min") == "sent"
    assert seen["timeout"] == 10.0


def test_names_unexplained_cells_first() -> None:
    rows = [
        ("i1", date(2026, 1, 5), "explained_provider", "OLD1"),
        ("i2", date(2026, 1, 5), "session_not_published", "WAIT"),
        ("i3", date(2026, 1, 6), "missing", "MISS"),
        ("i4", date(2026, 1, 6), "unmapped", "UNMP"),
    ]
    _, body, _ = ntfy_message("degraded", _verdict(rows), None, 5)
    assert "MISS" in body and "UNMP" in body
    assert "OLD1" not in body and "WAIT" not in body


def test_names_other_cells_when_none_is_unexplained() -> None:
    rows = [
        ("i1", date(2026, 1, 5), "explained_provider", "OLD1"),
        ("i2", date(2026, 1, 6), "session_not_published", "WAIT"),
    ]
    _, body, _ = ntfy_message("degraded", _verdict(rows), None, 5)
    assert "OLD1" in body and "WAIT" in body


def test_unresolved_members_counted() -> None:
    from dataclasses import replace

    verdict = replace(_verdict([]), reasons=("members_unresolved",), unresolved=3)
    _, body, _ = ntfy_message("degraded", verdict, None, 5)
    assert "members_unresolved 3" in body


def test_index_changes_below_the_body_whatever_the_outcome() -> None:
    lines = ["SPX +LNG +ROIV -ARE -MOS", "NDX t_0123456789abcdef0123"]
    assert ntfy_message("ok", None, None, 5, lines) == (
        "market-data: ok", "ok\nSPX +LNG +ROIV -ARE -MOS", "min")  # fmt: skip
    rows = [("a", date(2026, 1, 5), "missing", "AAA")]
    _, body, prio = ntfy_message("degraded", _verdict(rows), None, 5, lines)
    assert body.splitlines()[-1] == "SPX +LNG +ROIV -ARE -MOS" and prio == "high"
    _, body, prio = ntfy_message("error", None, "OSError", 5, lines)
    assert (body, prio) == ("error: OSError\nSPX +LNG +ROIV -ARE -MOS", "urgent")
