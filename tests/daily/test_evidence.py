"""Provider evidence read back from the raw archive: delistings and Tiingo absence proofs."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

from market_data.adapters.base import FetchResult
from market_data.adapters.massive import SYMBOLS_LIST_KEY, MassiveAdapter
from market_data.archive import MemoryArchive, RawArchive
from market_data.daily.evidence import (
    _tiingo_symbol,
    massive_active_figis,
    massive_delistings,
    tiingo_absent,
)

LISTS_CODE = "fake_lists"
EOD_CODE = "fake_eod"


def _symbols(rows: list[dict], *, active: str | None, at: int, status: str = "ok") -> FetchResult:
    body: dict = {"status": "OK", "results": rows}
    if active is not None:
        body[SYMBOLS_LIST_KEY] = {"market": "stocks", "active": active}
    return FetchResult(
        source_code=LISTS_CODE,
        source_symbol="*",
        kind="symbols",
        requested_from=None,
        requested_to=None,
        fetched_at=datetime(2026, 11, at, 6, 0, tzinfo=UTC),
        status=status,
        payload=json.dumps(body).encode(),
        content_type="application/json",
    )


def _eod(symbol: str, to: date, status: str, *, at: int = 1) -> FetchResult:
    return FetchResult(
        source_code=EOD_CODE,
        source_symbol=symbol,
        kind="prices",
        requested_from=date(2026, 10, 1),
        requested_to=to,
        fetched_at=datetime(2026, 11, at, 6, 0, tzinfo=UTC),
        status=status,
        payload=b"[]",
        content_type="application/json",
    )


class _Lists(MassiveAdapter):
    source_code = LISTS_CODE


def _adapter() -> MassiveAdapter:
    return _Lists(None)


def test_delistings_from_newest_inactive_list_only():
    archive = MemoryArchive()
    archive.put(_symbols([{"ticker": "OLD", "delisted_utc": "2026-01-05"}], active="false", at=1))
    archive.put(
        _symbols(
            [
                {"ticker": "AAA", "delisted_utc": "2026-11-20T00:00:00Z"},
                {"ticker": "BRK.B", "delisted_utc": "2026-11-18", "composite_figi": "BBG000000XX1"},
                {"ticker": "NODATE"},
            ],
            active="false",
            at=3,
        )
    )
    # a newer active list never replaces the inactive one; nor does a legacy fetch without the tag
    archive.put(_symbols([{"ticker": "LIVE", "delisted_utc": "2026-11-01"}], active="true", at=5))
    archive.put(_symbols([{"ticker": "LEGACY", "delisted_utc": "2026-11-01"}], active=None, at=6))
    assert massive_delistings(archive, _adapter()) == {
        "AAA": date(2026, 11, 20),
        "BRK.B": date(2026, 11, 18),
    }


def test_delistings_none_archived():
    assert massive_delistings(MemoryArchive(), _adapter()) == {}


def test_delistings_reused_ticker_keeps_latest_date():
    archive = MemoryArchive()
    rows = [
        {"ticker": "AAA", "delisted_utc": "2010-03-01"},
        {"ticker": "AAA", "delisted_utc": "2026-11-20"},
    ]
    archive.put(_symbols(rows, active="false", at=2))
    assert massive_delistings(archive, _adapter()) == {"AAA": date(2026, 11, 20)}


def test_delistings_on_disk_archive(tmp_path):
    archive = RawArchive(tmp_path)
    archive.put(_symbols([{"ticker": "AAA", "delisted_utc": "2026-11-20"}], active="false", at=2))
    assert massive_delistings(archive, _adapter()) == {"AAA": date(2026, 11, 20)}


def test_active_figis_from_newest_active_list_only():
    archive = MemoryArchive()
    archive.put(
        _symbols([{"ticker": "OLD", "composite_figi": "BBG000000OL1"}], active="true", at=1)
    )
    archive.put(
        _symbols(
            [
                {
                    "ticker": "NEW",
                    "composite_figi": "BBG000000NW1",
                    "share_class_figi": "BBG000000NW2",
                },
                {"ticker": "NOFIGI"},
            ],
            active="true",
            at=3,
        )
    )
    archive.put(
        _symbols([{"ticker": "GONE", "composite_figi": "BBG000000GN1"}], active="false", at=5)
    )
    archive.put(_symbols([], active="true", at=6, status="error"))
    assert massive_active_figis(archive, _adapter()) == {"BBG000000NW1"}
    # a newer empty answer is no list: the newest non-empty one still counts
    archive.put(_symbols([], active="true", at=7, status="empty"))
    assert massive_active_figis(archive, _adapter()) == {"BBG000000NW1"}


def test_active_figis_none_without_non_empty_list():
    assert massive_active_figis(MemoryArchive(), _adapter()) is None
    archive = MemoryArchive()
    archive.put(_symbols([], active="true", at=1, status="empty"))
    archive.put(
        _symbols([{"ticker": "GONE", "composite_figi": "BBG000000GN1"}], active="false", at=2)
    )
    assert massive_active_figis(archive, _adapter()) is None


def test_tiingo_absent_latest_not_found_or_empty():
    archive = MemoryArchive()
    archive.put(_eod("AAA", date(2026, 11, 20), "not_found", at=1))
    archive.put(_eod("AAA", date(2026, 11, 24), "empty", at=2))
    archive.put(_eod("AAA", date(2026, 11, 26), "ok", at=3))  # a later ok is no absence proof
    archive.put(_eod("AAA", date(2026, 11, 27), "error", at=4))
    archive.put(_eod("BRK-B", date(2026, 11, 19), "not_found"))
    archive.put(_eod("CCC", date(2026, 11, 19), "ok"))
    assert tiingo_absent(archive, EOD_CODE) == {
        "AAA": date(2026, 11, 24),
        "BRK-B": date(2026, 11, 19),
    }
    assert tiingo_absent(archive, "other") == {}


def test_tiingo_symbol_rule():
    assert _tiingo_symbol("BRK.B") == "BRK-B"
    assert _tiingo_symbol("BF/B") == "BF-B"
    assert _tiingo_symbol("AAA") == "AAA"
