"""Shared synthetic fixtures for the daily-job tests.

Only what the tests need today lives here. Later tasks extend it with the store, history and
transport fixtures (a file-catalogue store with the market contracts and ``sources`` approved,
a synthetic history under source ``my_export``, a snapshot dated D0, fake Massive and Tiingo
transports), following the patterns of ``tests/test_end_to_end.py``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from datetime import date

import pyarrow as pa
import pytest
from open_data_store.contracts.standard.market import PRICES


@pytest.fixture
def make_prices() -> Callable[[Iterable[tuple[str, date]]], pa.Table]:
    """A ``prices``-schema table from ``(source_code, valid_date)`` pairs, other columns null."""

    def build(rows: Iterable[tuple[str, date]]) -> pa.Table:
        rows = list(rows)
        cols = {f.name: [None] * len(rows) for f in PRICES.schema}
        cols["source_code"] = [s for s, _ in rows]
        cols["valid_date"] = [d for _, d in rows]
        return pa.table(cols, schema=PRICES.schema)

    return build
