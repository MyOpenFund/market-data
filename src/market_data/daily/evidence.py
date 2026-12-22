"""Provider evidence read back from the raw archive, for the verdict's ``explained_provider``.

Two archived proofs, both reused night after night (a proved delisted member is never re-asked):

- ``massive_delistings``: the daily source's inactive tickers list (the newest archived fetch of
  that list only, told apart by the adapter's ``symbols_list`` tag), ticker -> delisting date.
- ``massive_active_tickers``: the tickers of the newest archived active tickers list with their
  composite FIGIs: an instrument still listed under another ticker (a rename) is alive, never
  explained as delisted, and the fallback source is never asked for its old ticker.
- ``tiingo_absent``: per symbol of the fallback source, the latest session for which an archived
  per-symbol prices answer was ``not_found`` or ``empty``.

Source codes come from the adapter or a parameter, never a literal here.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from typing import TYPE_CHECKING

import pyarrow.compute as pc

from market_data.adapters.base import WHOLE_MARKET_SYMBOL, FetchResult

if TYPE_CHECKING:
    from market_data.adapters.massive import MassiveAdapter
    from market_data.archive import RawArchive

# The inactive list's tag as ``symbols_list`` returns it (the request parameters the adapter's
# whole-market symbols fetch keeps under ``SYMBOLS_LIST_KEY``, as canonical JSON).
INACTIVE_LIST = json.dumps({"market": "stocks", "active": "false"}, sort_keys=True)
ACTIVE_LIST = json.dumps({"market": "stocks", "active": "true"}, sort_keys=True)
_ABSENCE_STATUSES = ("not_found", "empty")
_PROOF_STATUSES = ("ok", "empty")


def _newest_list(
    archive: RawArchive,
    adapter: MassiveAdapter,
    tag: str,
    statuses: tuple[str, ...] = _PROOF_STATUSES,
) -> FetchResult | None:
    """The newest archived whole-market symbols fetch of one list with one of ``statuses``
    (the history is walked oldest-first, keeping only the last match: one payload held at a
    time besides the current one, never the whole history)."""
    newest: FetchResult | None = None
    for result in archive.history(adapter.source_code, WHOLE_MARKET_SYMBOL, "symbols"):
        if result.status in statuses and adapter.symbols_list(result) == tag:
            newest = result
    return newest


def massive_delistings(archive: RawArchive, adapter: MassiveAdapter) -> dict[str, date]:
    """Ticker -> delisting date (``valid_to`` - 1 day), from the newest archived inactive list.

    Only the newest fetch of the inactive list counts (an older one is superseded, an active-list
    or untagged fetch is never read). Rows without ``valid_to`` are ignored; a ticker listed more
    than once (a reused ticker) keeps its latest delisting date. No such fetch: ``{}``."""
    newest = _newest_list(archive, adapter, INACTIVE_LIST)
    if newest is None:
        return {}
    table = adapter.parse(newest)
    table = table.filter(pc.is_valid(table["valid_to"]))
    out: dict[str, date] = {}
    for symbol, valid_to in zip(
        table["source_symbol"].to_pylist(), table["valid_to"].to_pylist(), strict=True
    ):
        delisted = valid_to - timedelta(days=1)
        if symbol not in out or delisted > out[symbol]:
            out[symbol] = delisted
    return out


def massive_active_tickers(
    archive: RawArchive, adapter: MassiveAdapter
) -> dict[str, set[str]] | None:
    """Ticker -> composite FIGIs (an empty set when the list gives none) of the newest archived
    non-empty (status ``ok``) active tickers list.

    None when there is no such list: aliveness is then unproved, and the verdict never explains
    a member with a FIGI as delisted (an empty mapping would make that check vacuous)."""
    newest = _newest_list(archive, adapter, ACTIVE_LIST, ("ok",))
    if newest is None:
        return None
    out: dict[str, set[str]] = {}
    for r in adapter.parse(newest).to_pylist():
        figis = out.setdefault(r["source_symbol"], set())
        if r["id_scheme"] == "composite_figi":
            figis.add(r["id_value"])
    return out


def tiingo_absent(archive: RawArchive, tiingo_code: str) -> dict[str, date]:
    """Fallback symbol -> latest ``requested_to`` of its archived prices fetches answered
    ``not_found`` or ``empty`` (the reusable absence proof). Symbols with none are left out."""
    out: dict[str, date] = {}
    for symbol in archive.symbols(tiingo_code, "prices"):
        if symbol == WHOLE_MARKET_SYMBOL:
            continue
        ends = [
            r.requested_to
            for r in archive.history(tiingo_code, symbol, "prices")
            if r.status in _ABSENCE_STATUSES and r.requested_to is not None
        ]
        if ends:
            out[symbol] = max(ends)
    return out
