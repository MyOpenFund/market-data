"""Daily run report: schema validation, token guard, atomic JSON + Markdown."""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from market_data.daily.report import write_daily_report

TOKEN = "t_0123456789abcdef0123"


def _data() -> dict[str, Any]:
    return {
        "outcome": "degraded",
        "reasons": ["missing"],
        "sessions_done": ["2026-01-05", "2026-01-06"],
        "calls": {"tiingo": 3, "massive": 2},
        "compositions": {"idx": "2026-01-02"},
        "counts": {"ok": 10, "missing": 2},
        "gaps": [
            {"instrument_id": "i1", "session": "2026-01-05", "cls": "missing", "ticker": "AAA"},
            {"instrument_id": "i2", "session": "2026-01-06", "cls": "missing", "ticker": None},
        ],
        "to_recheck": 1,
        "foreign_pending": 0,
        "publish": {"rows": 12},
        "ntfy": "sent",
        "error": None,
        "precedence": {"prices": ["history", "daily"], "snapshots": ["history"]},
        "fallback": {"requested": 1, "skipped_budget": 0},
        "notes": ["tiingo_quota_persistence_off"],
        "steps": ["map: ok identifiers=0 run=r1"],
        "issues": [
            {
                "instrument_id": "i3",
                "session": "2026-01-06",
                "issue": "jump_without_action",
                "ticker": "CCC",
            }
        ],
        "counts_by_session": {
            "2026-01-05": {"ok": 5, "missing": 1},
            "2026-01-06": {"ok": 5, "missing": 1},
        },
        "members_unresolved": 0,
        "run": {"seconds": 12.5, "peak_rss_mib": 300},
    }


def test_round_trip(tmp_path: Path) -> None:
    out = tmp_path / "reports"
    js, md = write_daily_report(out, "r1", _data())
    assert js.name == "daily-r1-report.json" and md.name == "daily-r1-report.md"
    assert json.loads(js.read_text()) == _data()
    text = md.read_text()
    assert "degraded" in text and "AAA" in text
    assert not [p for p in out.iterdir() if p.suffix == ".tmp"]


def test_markdown_caps_gaps(tmp_path: Path) -> None:
    d = _data()
    d["gaps"] = [
        {"instrument_id": f"i{n}", "session": "2026-01-05", "cls": "missing", "ticker": f"T{n}"}
        for n in range(60)
    ]
    js, md = write_daily_report(tmp_path, "r2", d)
    assert len(json.loads(js.read_text())["gaps"]) == 60
    assert "and 10 more" in md.read_text()


def test_unknown_and_missing_key(tmp_path: Path) -> None:
    d = _data()
    d["extra"] = 1
    with pytest.raises(ValueError, match="extra"):
        write_daily_report(tmp_path, "r", d)
    d = _data()
    del d["calls"]
    with pytest.raises(ValueError, match="calls"):
        write_daily_report(tmp_path, "r", d)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("where", ["reasons", "gap", "error", "nested"])
def test_token_value_refused_without_echo(tmp_path: Path, where: str) -> None:
    d = deepcopy(_data())
    if where == "reasons":
        d["reasons"] = [TOKEN]
    elif where == "gap":
        d["gaps"][0]["ticker"] = TOKEN
    elif where == "error":
        d["error"] = TOKEN
    else:
        d["compositions"] = {"idx": TOKEN}
    with pytest.raises(ValueError) as e:
        write_daily_report(tmp_path, "r", d)
    assert TOKEN not in str(e.value)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    ("key", "bad"),
    [
        ("outcome", "fine"),
        ("reasons", "missing"),
        ("sessions_done", ["Jan 5"]),
        ("counts", {"ok": "3"}),
        ("counts", {"ok": True}),
        ("gaps", [{"instrument_id": "i", "session": "2026-01-05", "cls": "x"}]),
        (
            "gaps",
            [{"instrument_id": "i", "session": "bad", "cls": "x", "ticker": "A"}],
        ),
        ("to_recheck", "1"),
        ("ntfy", None),
        ("error", 3),
        ("issues", [{"instrument_id": "i", "session": "2026-01-05", "issue": "x"}]),
        ("issues", [{"instrument_id": "i", "session": "x", "issue": "x", "ticker": None}]),
        ("counts_by_session", {"Jan 5": {"ok": 1}}),
        ("counts_by_session", {"2026-01-05": {"ok": "1"}}),
        ("members_unresolved", -1),
        ("members_unresolved", True),
        ("run", {"seconds": 1.0}),
        ("run", {"seconds": -1.0, "peak_rss_mib": 1}),
        ("run", {"seconds": float("nan"), "peak_rss_mib": 1}),
        ("run", {"seconds": 1.0, "peak_rss_mib": 1.5}),
    ],
)
def test_type_errors_name_key_only(tmp_path: Path, key: str, bad: Any) -> None:
    d = _data()
    d[key] = bad
    with pytest.raises(ValueError, match=key) as e:
        write_daily_report(tmp_path, "r", d)
    assert "Jan 5" not in str(e.value)


@pytest.mark.parametrize(
    "embedded",
    ["missing t_0123456789abcdef0123", "a,t_0123456789abcdef0123,b", "x:t_0123456789abcdef0123zz"],
)
def test_embedded_token_refused(tmp_path: Path, embedded: str) -> None:
    d = _data()
    d["reasons"] = [embedded]
    with pytest.raises(ValueError) as e:
        write_daily_report(tmp_path, "r", d)
    assert "t_0123" not in str(e.value)


def test_token_shaped_key_redacted(tmp_path: Path) -> None:
    d = _data()
    d[TOKEN] = 1
    with pytest.raises(ValueError) as e:
        write_daily_report(tmp_path, "r", d)
    assert "t_0123" not in str(e.value)


@pytest.mark.parametrize(
    "ntfy", ["https://ntfy.invalid/topic", "failed:/nas/x", "sent ", "failed:", "failed:a b"]
)
def test_ntfy_field_strict(tmp_path: Path, ntfy: str) -> None:
    d = _data()
    d["ntfy"] = ntfy
    with pytest.raises(ValueError, match="ntfy"):
        write_daily_report(tmp_path, "r", d)


@pytest.mark.parametrize("err", ["/nas/private/x", "boom: failed", "", "a b", "https://x"])
def test_error_field_identifier_only(tmp_path: Path, err: str) -> None:
    d = _data()
    d["error"] = err
    with pytest.raises(ValueError, match="error"):
        write_daily_report(tmp_path, "r", d)


@pytest.mark.parametrize("rid", ["", "a/b", "..", "a..b", "x y", "r\n"])
def test_run_id_validated(tmp_path: Path, rid: str) -> None:
    with pytest.raises(ValueError, match="run_id"):
        write_daily_report(tmp_path, rid, _data())


def test_markdown_lists_issues_and_run(tmp_path: Path) -> None:
    _, md = write_daily_report(tmp_path, "r3", _data())
    text = md.read_text()
    assert "## Issues" in text and "| 2026-01-06 | jump_without_action | CCC |" in text
    assert "Run: 12.5 s, peak RSS 300 MiB" in text
    assert "Members unresolved: 0" in text
    assert "i3" not in text  # the instrument id stays in the JSON only


def test_issue_ticker_token_refused(tmp_path: Path) -> None:
    d = deepcopy(_data())
    d["issues"][0]["ticker"] = TOKEN
    with pytest.raises(ValueError, match="issues") as e:
        write_daily_report(tmp_path, "r", d)
    assert TOKEN not in str(e.value)


def test_the_repair_check(tmp_path: Path) -> None:
    """``failed`` is there only when the check itself failed: the other reports are as before."""
    found = {"checked": 2, "overwritten": {"aaaaaaaa": 1}, "unread": ["bbbbbbbb"]}
    none = {"checked": 0, "overwritten": {}, "unread": []}
    for name, repairs, said in (
        ("a", found, "2 checked; overwritten: aaaaaaaa (1 value(s)); file not readable: bbbbbbbb"),
        ("b", none, "0 checked; overwritten: none"),
        ("c", none | {"failed": "OSError"}, "not checked, the check failed: OSError"),
    ):
        _, md = write_daily_report(tmp_path, name, _data() | {"repairs": repairs})
        assert f"\n- Price repairs: {said}\n" in md.read_text()
    for bad in (None, "", "/private/path", "two words", TOKEN, 1):
        with pytest.raises(ValueError, match="repairs"):
            write_daily_report(tmp_path, "d", _data() | {"repairs": none | {"failed": bad}})


def test_composition_keys(tmp_path: Path) -> None:
    status = {"NDX": "good", "SPX": "list_late"}
    changes = {"SPX": ["+BRK.B", "+LNG 2026-12-18", "-ARE"]}
    data = _data() | {"composition_status": status, "composition_changes": changes}
    js, md = write_daily_report(tmp_path, "r4", data)
    assert json.loads(js.read_text())["composition_changes"] == changes
    assert "- Compositions: NDX good; SPX list_late +BRK.B +LNG 2026-12-18 -ARE" in md.read_text()
    off = _data() | {"composition_status": {}, "composition_changes": {}}
    _, md = write_daily_report(tmp_path, "r5", off)
    assert "Compositions" not in md.read_text()  # the step off: as before
    for key, bad in (
        ("composition_status", {"SPX": "two words"}),
        ("composition_status", ["good"]),
        ("composition_changes", {"SPX": "+LNG"}),
        ("composition_changes", {"SPX": ["LNG"]}),
        ("composition_changes", {"SPX": [f"+{TOKEN}"]}),
    ):
        with pytest.raises(ValueError, match=key):
            write_daily_report(tmp_path, "r6", data | {key: bad})
