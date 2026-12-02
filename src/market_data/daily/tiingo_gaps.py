"""Tiingo gap filling: which unexplained gaps to ask the fallback source for, within budget.

The nightly job asks only for the gaps of index members the verdict could not explain, and
only as far as the free plan allows while a reserve stays for the MCP. The planner is pure
(no request); ``symbols_left_this_month`` reads the adapter's quota state file read-only.
The job also lands its own ``instrument_identifiers`` rows for the symbols it requested (the
source has no symbols list); the nightly ``map`` step never closes or re-derives them.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS

from market_data.adapters._quota import QuotaState
from market_data.adapters.tiingo import FREE_PLAN_UNIQUE_SYMBOLS_PER_MONTH, SOURCE_CODE
from market_data.daily.symbols import tiingo_symbol

__all__ = [
    "TiingoPlan",
    "TiingoRequest",
    "plan_tiingo",
    "symbols_left_this_month",
    "tiingo_identifier_rows",
    "tiingo_symbol",
]

CANDIDATE_CLASSES = ("missing", "unmapped")  # cells with a published ticker worth asking for


@dataclass(frozen=True)
class TiingoRequest:
    instrument_id: str
    symbol: str
    start: date
    end: date


@dataclass(frozen=True)
class TiingoPlan:
    requests: list[TiingoRequest]
    skipped_budget: int  # requests left out for lack of budget (reason ``tiingo_budget``)
    skipped_absent: int  # requests left out: symbol already proved absent over the span
    skipped_conflict: int  # requests left out: symbol already planned for another instrument


def plan_tiingo(
    gaps: pa.Table,
    *,
    already_absent: Mapping[str, date],
    symbols_left_this_month: int,
    reserve: int,
    max_symbols: int,
) -> TiingoPlan:
    """One request per (instrument, ticker) run over its gap span (``missing`` and ``unmapped``
    cells with a non-blank ticker); a ticker change inside an instrument's gaps splits the
    request at the change. Oldest gap first (then instrument id). Skipped: a symbol proved
    absent up to the request's last session (``already_absent[symbol] >= end``); a symbol
    already planned for another instrument over an overlapping span (it would land one symbol on
    two instruments for the same dates; ``skipped_conflict``). At most
    ``min(max_symbols, symbols_left_this_month - reserve)`` distinct symbols (floor 0) are
    planned; requests beyond are counted in ``skipped_budget``."""
    rows = [
        (r["instrument_id"], r["session"], r["ticker"].strip())
        for r in gaps.to_pylist()
        if r["cls"] in CANDIDATE_CLASSES and r["ticker"] and r["ticker"].strip()
    ]
    units: list[list] = []  # [first, instrument_id, last, ticker], one per ticker run
    open_run: dict[str, list] = {}
    for instrument_id, session, ticker in sorted(rows, key=lambda r: (r[0], r[1])):
        run = open_run.get(instrument_id)
        if run is not None and run[3] == ticker:
            run[2] = session
        else:
            run = [session, instrument_id, session, ticker]
            open_run[instrument_id] = run
            units.append(run)
    units.sort(key=lambda u: (u[0], u[1], u[3]))
    budget = max(0, min(max_symbols, symbols_left_this_month - reserve))
    requests: list[TiingoRequest] = []
    planned: dict[str, list[TiingoRequest]] = {}
    skipped_absent = skipped_budget = skipped_conflict = 0
    for first, instrument_id, last, ticker in units:
        symbol = tiingo_symbol(ticker)
        proof = already_absent.get(symbol)
        if proof is not None and proof >= last:
            skipped_absent += 1
        elif any(
            o.instrument_id != instrument_id and o.start <= last and first <= o.end
            for o in planned.get(symbol, ())
        ):
            skipped_conflict += 1
        elif symbol not in planned and len(planned) >= budget:
            skipped_budget += 1
        else:
            request = TiingoRequest(instrument_id, symbol, first, last)
            planned.setdefault(symbol, []).append(request)
            requests.append(request)
    return TiingoPlan(requests, skipped_budget, skipped_absent, skipped_conflict)


def symbols_left_this_month(state_dir: Path | None, now: datetime) -> int:
    """Distinct symbols the free plan still allows this UTC month: the adapter's limit minus the
    symbols its quota state file records for the month of ``now`` (a timezone-aware datetime,
    else ValueError). Read-only (the file is never written). Persistence off (``state_dir`` None)
    or no file yet: nothing spent, the full monthly limit, as the adapter itself would start. A
    file that exists but cannot be read: 0 (fail closed, nothing is requested)."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    month = now.astimezone(UTC).strftime("%Y-%m")
    symbols = QuotaState(SOURCE_CODE, state_dir).month_symbols(month)
    if symbols is None:
        return 0
    return max(0, FREE_PLAN_UNIQUE_SYMBOLS_PER_MONTH - len(symbols))


def tiingo_identifier_rows(
    requests: Sequence[TiingoRequest], known_at: datetime, tiingo_code: str
) -> pa.Table:
    """``INSTRUMENT_IDENTIFIERS`` rows mapping each requested symbol to its instrument over the
    requested span (``valid_to`` the day after ``end``), landed by the job under ``tiingo_code``."""
    rows = [
        {
            "instrument_id": r.instrument_id,
            "id_scheme": "source_symbol",
            "id_value": f"{tiingo_code}:{r.symbol}",
            "valid_to": r.end + timedelta(days=1),
            "link_reason": None,
            "known_at_basis": "load_time",
            "valid_date": r.start,
            "known_at": known_at,
            "known_at_kind": "collected",
            "source_code": tiingo_code,
            "source_doc_id": None,
        }
        for r in requests
    ]
    return pa.Table.from_pylist(rows, schema=INSTRUMENT_IDENTIFIERS.schema)
