"""Which sessions the nightly job must fetch.

The decision rests on the store's prices, never on the fetch log: an early, still empty answer
is logged as fetched, so the log cannot say a session is priced.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.market.asof import sessions as _sessions

from market_data.pipeline import DEFAULT_MIC

__all__ = ["CatchupTooLargeError", "last_priced_session", "sessions_to_do"]


class CatchupTooLargeError(ValueError):
    """More sessions to fetch than the configured catch-up bound: no silent quota burn."""

    def __init__(self, count: int) -> None:
        super().__init__(
            f"{count} sessions to catch up exceeds the catch-up bound; a manual catch-up is needed"
        )
        self.count = count


def last_priced_session(prices: pa.Table, sources: Sequence[str]) -> date | None:
    """Newest ``valid_date`` holding a row of any of ``sources`` (None when there is none)."""
    if prices.num_rows == 0:
        return None
    mask = pc.is_in(prices["source_code"], value_set=pa.array(list(sources), pa.string()))
    return pc.max(prices.filter(mask)["valid_date"]).as_py()


def sessions_to_do(
    last: date,
    now: datetime,
    *,
    mic: str = DEFAULT_MIC,
    publication_delay: timedelta,
    max_catchup: int,
) -> list[date]:
    """Sessions of ``mic`` after ``last`` whose close plus ``publication_delay`` is ``<= now``."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    start = last + timedelta(days=1)
    end = now.astimezone(UTC).date()
    if start > end:
        return []
    cal = _sessions(mic, start, end)
    due = [
        d
        for d, close in zip(
            cal["session_date"].to_pylist(), cal["close_utc"].to_pylist(), strict=True
        )
        if close + publication_delay <= now
    ]
    if len(due) > max_catchup:
        raise CatchupTooLargeError(len(due))
    return due
