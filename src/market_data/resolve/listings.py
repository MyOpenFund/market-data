"""Exchange-qualified tickers from OpenFIGI (chantier 4, spec design 3).

A plain ticker is local to its market: two listings in two markets may share it. Each instrument
is asked to OpenFIGI once by its composite FIGI (``ID_BB_GLOBAL``); the answer's composite
exchange code qualifies its ticker: one ``ticker`` row valued ``"<ticker> <exchCode>"`` (upper
case, one space), always under ``openfigi`` (provenance), so ``"ABC LN"`` names one listing in
any market we add. The contract is unchanged (scheme ``ticker``).

- Jobs: every instrument with a composite FIGI (any source, not an empty window) and no
  ``openfigi`` qualified ticker yet: a re-run asks nothing for instruments already done.
- Dates: those of the instrument's latest plain ``ticker`` row (a delisted listing's life, or
  open); with no plain ticker, the load date, open.
- An answer whose ticker differs from the instrument's latest plain ticker is not applied
  (``mismatched``): the export's own label is the reference; a ``warning`` (nothing found) is
  ``unanswered``. Counts only, never a label.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import pyarrow as pa
from open_data_store.contracts.standard.market import INSTRUMENT_IDENTIFIERS
from open_data_store.market.asof import latest

from market_data.resolve.mapping import OPENFIGI_SOURCE

__all__ = ["ListingsResult", "composite_job", "composite_jobs", "qualified_tickers"]


@dataclass(frozen=True)
class ListingsResult:
    rows: pa.Table  # INSTRUMENT_IDENTIFIERS rows (qualified tickers)
    mismatched: int  # answers naming another ticker than the instrument's own: not applied
    unanswered: int  # OpenFIGI found nothing for the composite


def _live(r: Mapping[str, Any]) -> bool:
    """Not an empty (closed) window."""
    return r["valid_to"] is None or r["valid_to"] > r["valid_date"]


def _qualified(value: str) -> bool:
    return " " in value.strip()


def _rows(identifiers: pa.Table) -> list[dict[str, Any]]:
    if not identifiers.num_rows:
        return []
    return [r for r in latest(identifiers, INSTRUMENT_IDENTIFIERS.natural_key).to_pylist()
            if _live(r)]  # fmt: skip


def composite_job(figi: str) -> dict[str, str]:
    """The OpenFIGI job asking for a composite FIGI's listing."""
    return {"idType": "ID_BB_GLOBAL", "idValue": figi}


def composite_jobs(identifiers: pa.Table) -> list[tuple[str, str]]:
    """(instrument_id, composite FIGI) for every instrument without an ``openfigi`` qualified
    ticker: its latest composite (by start date), sorted by instrument."""
    composite: dict[str, tuple[date, str]] = {}
    done: set[str] = set()
    for r in _rows(identifiers):
        inst = r["instrument_id"]
        if (
            r["id_scheme"] == "ticker"
            and r["source_code"] == OPENFIGI_SOURCE
            and _qualified(r["id_value"])
        ):
            done.add(inst)
        elif r["id_scheme"] == "composite_figi":
            if inst not in composite or r["valid_date"] > composite[inst][0]:
                composite[inst] = (r["valid_date"], r["id_value"])
    return sorted((inst, figi) for inst, (_, figi) in composite.items() if inst not in done)


def _plain_ticker(rows: list[dict[str, Any]], inst: str) -> dict[str, Any] | None:
    """The instrument's latest plain ticker (by start), its span widened to every row of the same
    value (an adapter's since 2005 and the export's from its date: since 2005)."""
    plain = [
        r for r in rows
        if r["instrument_id"] == inst
        and r["id_scheme"] == "ticker"
        and not _qualified(r["id_value"])
    ]  # fmt: skip
    if not plain:
        return None
    top = max(plain, key=lambda r: r["valid_date"])
    same = [r for r in plain if r["id_value"].strip().upper() == top["id_value"].strip().upper()]
    ends = [r["valid_to"] for r in same]
    return {**top, "valid_date": min(r["valid_date"] for r in same),
            "valid_to": None if None in ends else max(ends)}  # fmt: skip


def qualified_tickers(
    pairs: Sequence[tuple[str, str]],
    answers: Sequence[Mapping[str, Any]],
    identifiers: pa.Table,
    *,
    load_time: datetime,
) -> ListingsResult:
    """The qualified ``ticker`` rows the OpenFIGI ``answers`` (aligned with ``pairs``) give."""
    if len(pairs) != len(answers):
        raise ValueError(f"{len(pairs)} job(s) not aligned with {len(answers)} answer(s)")
    rows = _rows(identifiers)
    out: list[dict[str, Any]] = []
    mismatched = unanswered = 0
    for (inst, figi), result in zip(pairs, answers, strict=True):
        data = [d for d in result.get("data") or () if d.get("ticker") and d.get("exchCode")]
        entry = next((d for d in data if d.get("compositeFIGI") == figi), data[0] if data else None)
        if entry is None:
            unanswered += 1
            continue
        ticker, exch = str(entry["ticker"]).strip().upper(), str(entry["exchCode"]).strip().upper()
        plain = _plain_ticker(rows, inst)
        if plain is not None and plain["id_value"].strip().upper() != ticker:
            mismatched += 1
            continue
        start, end = (plain["valid_date"], plain["valid_to"]) if plain else (load_time.date(), None)
        out.append({
            "instrument_id": inst, "id_scheme": "ticker", "id_value": f"{ticker} {exch}",
            "valid_to": end, "link_reason": None, "known_at_basis": "load_time",
            "valid_date": start, "known_at": load_time, "known_at_kind": "collected",
            "source_code": OPENFIGI_SOURCE, "source_doc_id": None,
        })  # fmt: skip
    table = pa.Table.from_pylist(out, schema=INSTRUMENT_IDENTIFIERS.schema)
    return ListingsResult(table, mismatched, unanswered)
