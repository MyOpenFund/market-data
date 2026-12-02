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

__all__ = [
    "TiingoPlan",
    "TiingoRequest",
    "plan_tiingo",
    "symbols_left_this_month",
    "tiingo_identifier_rows",
    "tiingo_symbol",
]

CANDIDATE_CLASSES = ("missing", "unmapped")  # cells with a published ticker worth asking for


def tiingo_symbol(ticker: str) -> str:
    """The fallback source's spelling of a plain ticker: ``.`` and ``/`` become ``-``, upper-case,
    nothing else."""
    return ticker.replace(".", "-").replace("/", "-").upper()


@dataclass(frozen=True)
class TiingoRequest:
    instrument_id: str
    symbol: str
    start: date
    end: date


@dataclass(frozen=True)
class TiingoPlan:
    requests: list[TiingoRequest]
    skipped_budget: int  # instruments left out for lack of budget (reason ``tiingo_budget``)
    skipped_absent: int  # instruments left out: already proved absent for their whole span


def plan_tiingo(
    gaps: pa.Table,
    *,
    already_absent: Mapping[str, date],
    symbols_left_this_month: int,
    reserve: int,
    max_symbols: int,
) -> TiingoPlan:
    """One request per instrument over its gap span (``missing`` and ``unmapped`` cells with a
    ticker), oldest gap first (then instrument id). An instrument whose symbol is proved absent
    up to its last gap session (``already_absent[symbol] >= end``) is skipped. At most
    ``min(max_symbols, symbols_left_this_month - reserve)`` distinct symbols (floor 0) are
    planned; the instruments beyond are counted in ``skipped_budget``."""
    spans: dict[str, list] = {}  # instrument -> [first, last, ticker at the first session]
    for row in gaps.to_pylist():
        ticker = row["ticker"]
        if row["cls"] not in CANDIDATE_CLASSES or not ticker:
            continue
        s, entry = row["session"], spans.get(row["instrument_id"])
        if entry is None:
            spans[row["instrument_id"]] = [s, s, ticker]
        else:
            if s < entry[0]:
                entry[0], entry[2] = s, ticker
            entry[1] = max(entry[1], s)
    budget = max(0, min(max_symbols, symbols_left_this_month - reserve))
    requests: list[TiingoRequest] = []
    chosen: set[str] = set()
    skipped_absent = skipped_budget = 0
    for instrument_id, (first, last, ticker) in sorted(
        spans.items(), key=lambda kv: (kv[1][0], kv[0])
    ):
        symbol = tiingo_symbol(ticker)
        proof = already_absent.get(symbol)
        if proof is not None and proof >= last:
            skipped_absent += 1
        elif symbol not in chosen and len(chosen) >= budget:
            skipped_budget += 1
        else:
            chosen.add(symbol)
            requests.append(TiingoRequest(instrument_id, symbol, first, last))
    return TiingoPlan(requests, skipped_budget, skipped_absent)


def symbols_left_this_month(state_dir: Path | None, now: datetime) -> int:
    """Distinct symbols the free plan still allows this UTC month: the adapter's limit minus the
    symbols its quota state file records for the month of ``now``. Read-only (the file is never
    written). A missing, unreadable or disabled state (``state_dir`` None) counts as nothing
    spent: the full monthly limit, as the adapter itself would start."""
    month = now.astimezone(UTC).strftime("%Y-%m")
    stored = QuotaState(SOURCE_CODE, state_dir)._load()
    spent = len(stored[2]) if stored is not None and stored[1] == month else 0
    return max(0, FREE_PLAN_UNIQUE_SYMBOLS_PER_MONTH - spent)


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
