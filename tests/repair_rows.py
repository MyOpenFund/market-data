"""Rows for the repair tests. Every price, name and date-to-price link is made up."""

from __future__ import annotations

import math
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
from open_data_store.contracts.standard.market import (
    CORPORATE_ACTIONS,
    INSTRUMENT_IDENTIFIERS,
    PRICES,
)

CODE = "my_broker"
ONE, TWO = "mof:" + "1" * 32, "mof:" + "2" * 32
AS_OF = datetime(2026, 11, 1, tzinfo=UTC)
WHY = "the closes are off the grid"


def weekdays(start: date, n: int) -> list[date]:
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out


def true_close(i: int, base: float = 40.0) -> float:
    """A close in cents; moves under 2 % a day."""
    return round(base * (1 + 0.05 * math.sin(i / 7) + 0.004 * math.sin(i * 2.3)), 2)


def at_close(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 21, tzinfo=UTC)


def price(day: date, close: float, symbol: str = "S1", **over) -> dict:
    row = dict.fromkeys(PRICES.schema.names)
    row.update(
        source_symbol=symbol,
        close=close,
        currency="USD",
        price_basis="raw",
        known_at_basis="session_close",
        valid_date=day,
        known_at=at_close(day),
        known_at_kind="published",
        source_code=CODE,
        volume=1000,
    )
    row.update(over)
    return row


def action(day: date, kind: str, symbol: str = "S1", **over) -> dict:
    row = dict.fromkeys(CORPORATE_ACTIONS.schema.names)
    row.update(
        source_symbol=symbol,
        action_type=kind,
        action_seq=0,
        known_at_basis="ex_date_assumed",
        valid_date=day,
        known_at=at_close(day),
        known_at_kind="published",
        source_code=CODE,
    )
    row.update(over)
    return row


def identifier(instrument: str, scheme: str, value: str, start=date(1990, 1, 1), end=None) -> dict:
    row = dict.fromkeys(INSTRUMENT_IDENTIFIERS.schema.names)
    row.update(
        instrument_id=instrument,
        id_scheme=scheme,
        id_value=value,
        valid_to=end,
        known_at_basis="load_time",
        valid_date=start,
        known_at=datetime(2026, 10, 1, tzinfo=UTC),
        known_at_kind="collected",
        source_code=CODE,
    )
    return row


def mapped(instrument: str = ONE, symbol: str = "S1", **over) -> dict:
    return identifier(instrument, "source_symbol", f"{CODE}:{symbol}", **over)


def prices(rows) -> pa.Table:
    return pa.Table.from_pylist(list(rows), schema=PRICES.schema)


def actions(rows=()) -> pa.Table:
    return pa.Table.from_pylist(list(rows), schema=CORPORATE_ACTIONS.schema)


def identifiers(rows=None) -> pa.Table:
    return pa.Table.from_pylist(rows or [mapped()], schema=INSTRUMENT_IDENTIFIERS.schema)


def order(**over) -> dict:
    base = {
        "kind": "scale",
        "why": WHY,
        "source_code": CODE,
        "source_symbol": "S1",
        "instrument_id": ONE,
        "as_of": AS_OF.isoformat(),
        "factor": 2.71828,
    }
    base.update({k.rstrip("_"): v for k, v in over.items()})
    return {k: v for k, v in base.items() if v is not None}
