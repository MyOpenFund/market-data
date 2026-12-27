"""Python API: daily prices for a few instruments, raw or as a total-return index (spec §10).

``prices(instruments, start, end, ...)`` is the one code path the MCP tool ``market_prices`` and a
notebook call; the profile is configuration.

Profile ``none`` (default: the README "Try it")
    A live fetch with the caller's own key (``api_key``, else ``TIINGO_API_KEY`` /
    ``MASSIVE_API_KEY``) through the chosen adapter (``source``: ``tiingo`` by default, the deep
    free history; ``massive`` allowed, inside its plan's history window; a decimal volume is
    rounded by ``MOF_MARKET_VOLUME_ROUNDING``, as on the store path). Inputs are the
    adapter's own symbols (tickers, e.g. ``BRK-B`` on Tiingo), used as given. The payloads are
    parsed and built in memory (``archive.MemoryArchive`` read by the same builder as the store
    path, so ``known_at`` follows spec §7.3); nothing is archived, catalogued or written, except
    the adapter's own quota state. Each input maps to an in-memory id ``"live:<source>:<symbol>"``
    (an identity mapping): **these ids are not store instrument ids** and mean nothing outside
    the returned table. Rows carry that id and the ``input`` label (a present-time lookup:
    the caller's own words). With ``total_return`` the store's recipes run on those rows
    (``resolve_prices``, ``resolve_actions``, ``total_return``). Returning to the caller data
    fetched with the caller's own key is not redistribution: no licence gate (spec §13). Massive
    actions are whole-market lists: a total return through Massive pages through every dividend
    and split of the range (slow at the free plan's 5 requests a minute). ``as_of`` here dates
    the identity rows and bounds the recipe's read, nothing more: the data is fetched now, with
    what the source knows today (actions and corrections included).

Profile ``server``
    Reads a store (``store``, else ``Store.open()`` from the environment); no row is dropped
    for its licence (the owner of the store answers for its use). The identifiers are read
    first (latest); then only the requested instruments' series are read from ``prices`` (and
    ``corporate_actions`` for a total return), as known at ``as_of``, through natural-key
    filters: a call never reads the whole store. Inputs are tickers, CIKs (digits, zero-padded
    to 10), FIGIs (``figi``, ``composite_figi``, ``share_class_figi``) or instrument ids
    (``mof:...``), resolved through the latest mapping (spec §9.3: the identifier rows open
    today; a label closed since names nothing, whatever ``as_of``). ``source`` reads that one
    source only. Otherwise the first source with a row wins per instrument and session, in
    ``effective_precedence`` order: the codes of ``precedence`` first, then the file sources
    (``origin == "file"`` in the store's ``sources`` declarations: the long history), then the
    adapters in ``MOF_MARKET_ADAPTERS`` order (the daily provider continuing it), then the rest
    alphabetically (sources a ``precedence`` leaves out rank last, never ignored; codes with
    rows but no declaration, from before declarations, are read too). Two file sources left
    out of ``precedence`` for one requested instrument: ``AmbiguousSourceError``, never a
    silent pick. The declarations are read from the store at call time (``describe_sources``),
    as they stand now, whatever ``as_of``: a reproducible as-of backtest passes an explicit
    ``precedence``. For a total return (``actions_from="winning_source"``, the default), each
    source's actions count only on the sessions its prices win (the first valid price at or
    after the ex-date): conventions differ across sources (spec G5); a session where an action
    of another source was dropped carries the flag ``action_of_other_source_dropped``
    (``ACTION_OF_OTHER_SOURCE_DROPPED``). ``actions_from="any"``: every action of the
    instrument's series counts, resolved per ex-date in the same precedence.
    Output is keyed by ``instrument_id`` only: an as-of answer carries no label.

Output (sorted by instrument_id, session_date; ``start``..``end`` inclusive)
    ``adjust="raw"``: ``RAW_LIVE_SCHEMA`` / ``RAW_SERVER_SCHEMA`` (raw close, volume, currency,
    source_code). ``adjust="total_return"``: ``TOTAL_RETURN_LIVE_SCHEMA`` /
    ``TOTAL_RETURN_SERVER_SCHEMA`` (``tr_index`` based 1.0 on the first session of the range
    with a valid price, and the recipe's ``flags``, plus ``action_of_other_source_dropped`` in the
    server profile).

Errors (``ApiError``, a ``ValueError``): ``MissingKeyError`` (no key for the live source; the
key itself is never shown), ``UnknownInstrumentError`` (inputs nothing names, listed as the
caller wrote them, never a stored label), ``AmbiguousInstrumentError`` (an input naming several
instruments), ``UnknownSourceError`` (a ``source`` or ``precedence`` code neither declared nor
holding a series of the requested instruments), ``AmbiguousSourceError`` (two file sources left
unordered for one requested instrument; only codes are named), ``NoDataError`` (none: a symbol
the source returned no row for over the range, either adapter; server: an input ``source=`` has
no price for over the range), and a plain ``ApiError`` when two series of the winning source
give one instrument different rows on one session (server; only the caller's inputs are named).
The server profile resolves only the requested instruments' series and returns only the
requested instruments (a symbol reused by another instrument on other dates contributes its
rows of the requested windows only); an unrelated instrument fails a request only through a
series it shares with a requested one, and the message still names the caller's inputs only.
"""

from __future__ import annotations

import bisect
import math
import os
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.contracts.base import Contract
from open_data_store.contracts.standard.market import (
    CORPORATE_ACTIONS,
    INSTRUMENT_IDENTIFIERS,
    PRICES,
)
from open_data_store.market.asof import latest, sessions
from open_data_store.market.returns import resolve_actions, resolve_prices, total_return
from open_data_store.sources import SourceInfo, describe_sources

from market_data.adapters.base import (
    Adapter,
    Secret,
    allowed_adapters,
    volume_rounding_from_env,
)
from market_data.archive import MemoryArchive
from market_data.build import build_actions, build_prices

__all__ = [
    "ACTION_OF_OTHER_SOURCE_DROPPED",
    "DEFAULT_LIVE_SOURCE",
    "DEFAULT_MIC",
    "LIVE_PREFIX",
    "LIVE_SOURCES",
    "LABEL_SCHEMES",
    "RAW_LIVE_SCHEMA",
    "RAW_SERVER_SCHEMA",
    "TOTAL_RETURN_LIVE_SCHEMA",
    "TOTAL_RETURN_SERVER_SCHEMA",
    "AmbiguousInstrumentError",
    "AmbiguousSourceError",
    "ApiError",
    "MissingKeyError",
    "NoDataError",
    "PRICE_SPANS_SCHEMA",
    "UnknownInstrumentError",
    "UnknownSourceError",
    "effective_precedence",
    "price_spans",
    "prices",
]

DEFAULT_LIVE_SOURCE = "tiingo"
DEFAULT_MIC = "XNYS"
LIVE_PREFIX = "live:"
# Identifier schemes an input may name in the server profile (instrument ids are taken as is).
LABEL_SCHEMES = ("ticker", "isin", "cik", "figi", "composite_figi", "share_class_figi")
_CIK_WIDTH = 10
_ADJUST = ("raw", "total_return")
_PROFILES = ("none", "server")
_ACTIONS_FROM = ("winning_source", "any")
# total-return flag of a session where an action of a source other than the winning one was
# dropped (``actions_from="winning_source"``); same convention as the recipe's flags
ACTION_OF_OTHER_SOURCE_DROPPED = "action_of_other_source_dropped"
_IDENTITY_FROM = date(1900, 1, 1)  # the in-memory identity mapping covers every row
_MAX_LISTED = 20  # inputs quoted in an error message
MAX_CANDIDATES = 10  # candidates listed per ambiguous input (the error message and ``candidates``)

_RAW = [
    pa.field("session_date", pa.date32()),
    pa.field("close", pa.float64()),
    pa.field("volume", pa.int64()),
    pa.field("currency", pa.string()),
    pa.field("source_code", pa.string()),
]
_TR = [pa.field("session_date", pa.date32()), pa.field("tr_index", pa.float64())]
_TR += [pa.field("flags", pa.string())]
_ID = pa.field("instrument_id", pa.string())
_INPUT = pa.field("input", pa.string())
RAW_LIVE_SCHEMA = pa.schema([_ID, _INPUT, *_RAW])
RAW_SERVER_SCHEMA = pa.schema([_ID, *_RAW])
TOTAL_RETURN_LIVE_SCHEMA = pa.schema([_ID, _INPUT, *_TR])
TOTAL_RETURN_SERVER_SCHEMA = pa.schema([_ID, *_TR])


class ApiError(ValueError):
    """A request ``prices`` cannot answer; the message says why and never holds a key."""


class MissingKeyError(ApiError):
    """No key for the live source."""


class UnknownSourceError(ApiError):
    """Source codes (``source=`` or ``precedence=``) nobody declares and no requested
    instrument's series carries; ``codes`` lists them."""

    def __init__(self, codes: Sequence[str]) -> None:
        self.codes = tuple(codes)
        super().__init__(
            f"no such source in this base: {list(self.codes[:_MAX_LISTED])} (neither declared "
            "nor holding a series of the requested instruments)"
        )


class AmbiguousSourceError(ApiError):
    """Two or more file sources, none ordered by ``precedence``, hold series of one requested
    instrument; ``codes`` lists them (codes only, never a series)."""

    def __init__(self, codes: Iterable[str]) -> None:
        self.codes = tuple(sorted(set(codes)))
        super().__init__(
            f"file sources {list(self.codes[:_MAX_LISTED])} both hold series of a requested "
            "instrument: pass precedence= to order them (or source= to read one)"
        )


class UnknownInstrumentError(ApiError):
    """Inputs that name no instrument; ``inputs`` lists them as the caller wrote them."""

    def __init__(self, inputs: Sequence[str], why: str) -> None:
        self.inputs = tuple(inputs)
        shown = list(self.inputs[:_MAX_LISTED])
        super().__init__(f"{len(self.inputs)} unknown instrument(s) ({why}): {shown}")


class NoDataError(ApiError):
    """Inputs the source returned no row for over the range; ``inputs`` lists them."""

    def __init__(self, message: str, inputs: Sequence[str]) -> None:
        self.inputs = tuple(inputs)
        super().__init__(message)


@dataclass(frozen=True)
class Candidate:
    """One instrument an ambiguous input names: what tells it apart (from the store's latest
    identifier rows) and its life (first and last mapping dates; ``last`` None while trading)."""

    instrument_id: str
    tickers: tuple[str, ...]  # exchange-qualified ("ABC LN"); empty when none is known
    name: str | None
    isin: str | None
    composite_figi: str | None
    first: date | None
    last: date | None

    def describe(self) -> str:
        parts = [", ".join(self.tickers) or self.instrument_id]
        extra = (
            self.name,
            self.isin and f"ISIN {self.isin}",
            self.composite_figi and f"FIGI {self.composite_figi}",
        )
        parts += [p for p in extra if p]
        life = f"{self.first or '?'} to {self.last or 'today'}"
        return f"{' | '.join(parts)} ({life})"


class AmbiguousInstrumentError(ApiError):
    """Inputs that name several instruments; ``inputs`` lists them, ``candidates`` maps each to
    the instruments it names (at most ``MAX_CANDIDATES``): never a silent pick."""

    def __init__(
        self,
        inputs: Sequence[str],
        candidates: Mapping[str, Sequence[Candidate]] | None = None,
    ) -> None:
        self.inputs = tuple(inputs)
        self.candidates = {k: tuple(v)[:MAX_CANDIDATES] for k, v in (candidates or {}).items()}
        lines = [
            f"{i}: " + "; ".join(c.describe() for c in self.candidates.get(i, ()))
            for i in self.inputs[:_MAX_LISTED]
            if self.candidates.get(i)
        ]
        detail = ("\n" + "\n".join(lines)) if lines else f": {list(self.inputs[:_MAX_LISTED])}"
        super().__init__(
            f"{len(self.inputs)} input(s) name several instruments; pass a qualified ticker "
            f'("ABC LN"), an ISIN, a FIGI or an instrument id{detail}'
        )


def _key_envs() -> dict[str, str]:
    from market_data.adapters import massive, tiingo

    return {tiingo.SOURCE_CODE: tiingo.API_KEY_ENV, massive.SOURCE_CODE: massive.API_KEY_ENV}


def _key_help(source: str) -> str:
    """How to get the free key of ``source`` (the adapter's own words)."""
    from market_data.adapters import massive, tiingo

    return {tiingo.SOURCE_CODE: tiingo.KEY_HELP, massive.SOURCE_CODE: massive.KEY_HELP}[source]


LIVE_SOURCES = ("tiingo", "massive")


def _live_adapter(source: str, api_key: str | Secret | None) -> Adapter:
    """The live adapter of ``source`` keyed with the caller's key (argument, else env)."""
    env = _key_envs()[source]
    raw = api_key.reveal() if isinstance(api_key, Secret) else (api_key or "")
    if not raw.strip():
        raw = os.environ.get(env, "")
    if not raw.strip():
        raise MissingKeyError(
            f"no {source} API key: pass api_key= or {_key_help(source)} (the 'none' profile "
            "never uses a shared key)"
        )
    key = Secret(raw.strip())
    if source == "tiingo":
        from market_data.adapters.tiingo import TiingoAdapter

        return TiingoAdapter(key, volume_rounding=volume_rounding_from_env())
    from market_data.adapters.massive import MassiveAdapter

    return MassiveAdapter(key, volume_rounding=volume_rounding_from_env())


def _inputs(instruments: Sequence[str]) -> list[str]:
    if isinstance(instruments, str) or not isinstance(instruments, Iterable):
        raise ValueError("instruments must be a sequence of strings, e.g. ['AAPL']")
    out: list[str] = []
    for item in instruments:
        if not isinstance(item, str) or not item.strip():
            raise ValueError("every instrument must be a non-empty string")
        if item.strip() not in out:
            out.append(item.strip())
    if not out:
        raise ValueError("pass at least one instrument")
    return out


def _aware(value: datetime | None) -> datetime:
    if value is None:
        return datetime.now(UTC)
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("as_of must be a timezone-aware datetime")
    return value


def prices(
    instruments: Sequence[str],
    start: date,
    end: date,
    *,
    source: str | None = None,
    adjust: Literal["raw", "total_return"] = "raw",
    profile: Literal["none", "server"] = "none",
    store: Any = None,
    api_key: str | Secret | None = None,
    as_of: datetime | None = None,
    mic: str = DEFAULT_MIC,
    adapter: Adapter | None = None,
    precedence: Sequence[str] | None = None,
    actions_from: Literal["winning_source", "any"] = "winning_source",
) -> pa.Table:
    """Daily prices of ``instruments`` from ``start`` to ``end`` (inclusive); see the module
    docstring for the profiles, the output and the errors.

    ``as_of`` (tz-aware, default now): server, the store read as known then; none, the
    recipe's read of the in-memory rows and the date of the identity rows only: the data is
    fetched now, so actions and corrections the source knows today apply whatever ``as_of``
    (only a store keeps earlier vintages). ``mic``: the session calendar. ``adapter``: an
    adapter to use instead of building the live one from ``source`` and the key (tests, a
    custom adapter); the caller closes it. ``precedence`` (server): source codes in order, the
    first with a row wins per (instrument, session), so one series spans a junction (a history
    file, then a daily provider); sources it leaves out rank after it in the default order
    (``effective_precedence``); ``source=`` still reads one source only. ``actions_from``
    (server, total return): ``"winning_source"`` (default), a source's corporate actions count
    only on the sessions where its prices win (sources' conventions differ, spec G5), and a
    session where an action of another source is dropped carries the flag
    ``ACTION_OF_OTHER_SOURCE_DROPPED``; ``"any"``, every action of the instrument's series
    counts, resolved per ex-date in the same precedence (a price-only source then takes
    another source's splits and dividends). The declarations (file sources first in the
    default order) are read as stored now, whatever ``as_of``: a reproducible as-of backtest
    passes an explicit ``precedence``."""
    if adjust not in _ADJUST:
        raise ValueError(f"adjust must be one of {_ADJUST}, got {adjust!r}")
    if profile not in _PROFILES:
        raise ValueError(f"profile must be one of {_PROFILES}, got {profile!r}")
    if start > end:
        raise ValueError(f"start {start.isoformat()} is after end {end.isoformat()}")
    if actions_from not in _ACTIONS_FROM:
        raise ValueError(f"actions_from must be one of {_ACTIONS_FROM}, got {actions_from!r}")
    labels = _inputs(instruments)
    at = _aware(as_of)
    order = _precedence(precedence)
    if profile == "none":
        if order:
            raise ValueError("precedence applies to the server profile only (one live source)")
        return _live(labels, start, end, source, adjust, at, mic, api_key, adapter)
    return _server(labels, start, end, source, adjust, at, mic, store, order, actions_from)


def _precedence(precedence: Sequence[str] | None) -> tuple[str, ...]:
    if precedence is None:
        return ()
    if isinstance(precedence, str):
        raise TypeError("precedence must be a sequence of source codes, not a string")
    order = tuple(dict.fromkeys(precedence))
    if not all(isinstance(c, str) and c for c in order):
        raise ValueError("precedence must hold source codes (non-empty strings)")
    return order


# --- profile none ------------------------------------------------------------------------------


def _identity(source: str, symbols: Sequence[str], known_at: datetime) -> pa.Table:
    rows = [
        {
            "instrument_id": f"{LIVE_PREFIX}{source}:{s}",
            "id_scheme": "source_symbol",
            "id_value": f"{source}:{s}",
            "valid_to": None,
            "link_reason": None,
            "known_at_basis": "load_time",
            "valid_date": _IDENTITY_FROM,
            "known_at": known_at,
            "known_at_kind": "collected",
            "source_code": source,
            "source_doc_id": None,
        }
        for s in symbols
    ]
    return pa.Table.from_pylist(rows, schema=INSTRUMENT_IDENTIFIERS.schema)


def _live(
    symbols: list[str],
    start: date,
    end: date,
    source: str | None,
    adjust: str,
    as_of: datetime,
    mic: str,
    api_key: str | Secret | None,
    adapter: Adapter | None,
) -> pa.Table:
    if adapter is None:
        code = source or DEFAULT_LIVE_SOURCE
        if code not in LIVE_SOURCES:
            raise ValueError(f"source must be one of {LIVE_SOURCES} in profile 'none'")
        live = _live_adapter(code, api_key)
        try:
            return _live_with(live, symbols, start, end, adjust, as_of, mic)
        finally:
            live.close()  # type: ignore[attr-defined]
    if source is not None and source != adapter.source_code:
        raise ValueError(f"source {source!r} does not match the adapter's {adapter.source_code!r}")
    return _live_with(adapter, symbols, start, end, adjust, as_of, mic)


def _live_with(
    adapter: Adapter,
    symbols: list[str],
    start: date,
    end: date,
    adjust: str,
    as_of: datetime,
    mic: str,
) -> pa.Table:
    code = adapter.source_code
    memory = MemoryArchive()
    for result in adapter.fetch("prices", symbols, start, end):
        memory.put(result)
    if adjust == "total_return" and getattr(adapter, "actions_fetch_kind", "actions") == "actions":
        for result in adapter.fetch("actions", [], start, end):
            memory.put(result)
    missing = [
        s
        for s in symbols
        if any(r.status == "not_found" for r in memory.history(code, s, "prices"))
    ]
    if missing:
        raise UnknownInstrumentError(missing, f"{code} knows no such symbol")
    built = build_prices(memory, adapter, symbols, mic=mic).table  # type: ignore[arg-type]
    built = _in_range(built, "valid_date", start, end)
    present = set(built["source_symbol"].to_pylist())
    empty = [s for s in symbols if s not in present]
    if empty:
        raise NoDataError(
            f"no data for {empty[:_MAX_LISTED]} from {code} between {start.isoformat()} and "
            f"{end.isoformat()}",
            empty,
        )
    identifiers = _identity(code, symbols, as_of)
    resolved = resolve_prices(built, identifiers, as_of=as_of, precedence=())
    label = {f"{LIVE_PREFIX}{code}:{s}": s for s in symbols}
    if adjust == "raw":
        out = _raw(resolved, start, end)
        return _with_input(out, label, RAW_LIVE_SCHEMA)
    actions = resolve_actions(
        build_actions(memory, adapter, symbols, mic=mic).table,  # type: ignore[arg-type]
        identifiers,
        as_of=as_of,
        precedence=(),
    )
    out = _total_return(resolved, actions, start, end, mic)
    return _with_input(out, label, TOTAL_RETURN_LIVE_SCHEMA)


def _with_input(table: pa.Table, label: dict[str, str], schema: pa.Schema) -> pa.Table:
    inputs = pa.array([label[i] for i in table["instrument_id"].to_pylist()], pa.string())
    return table.add_column(1, "input", inputs).cast(schema)


# --- profile server ----------------------------------------------------------------------------


def effective_precedence(
    given: Sequence[str],
    present: Mapping[str, SourceInfo | None],
    adapters_order: Sequence[str],
) -> tuple[str, ...]:
    """Source order of a server read: ``given`` first, then the codes of ``present`` it leaves
    out: the file sources (``origin == "file"``, alphabetically), then the adapters in
    ``adapters_order`` (``MOF_MARKET_ADAPTERS`` order), then the rest alphabetically (other
    adapters, operator sources, undeclared codes: ``None``)."""
    order = list(dict.fromkeys(given))
    rest = [c for c in present if c not in order]
    order += sorted(c for c in rest if _is_file(present[c]))
    order += [c for c in dict.fromkeys(adapters_order) if c in rest and c not in order]
    order += sorted(c for c in rest if c not in order)
    return tuple(order)


def _is_file(info: SourceInfo | None) -> bool:
    return info is not None and info.origin == "file"


def _normalised(value: str) -> list[tuple[str, str]]:
    """(scheme, value) pairs an input may stand for."""
    if value.isdigit():
        return [("cik", value.zfill(_CIK_WIDTH))]
    upper = " ".join(value.upper().split())  # "  sap  gy " -> "SAP GY" (stored with one space)
    return [(s, upper) for s in LABEL_SCHEMES if s != "cik"]


def _resolve_inputs(
    labels: list[str], identifiers: pa.Table, on: date | Sequence[date]
) -> dict[str, str]:
    """input -> instrument_id, through the identifier rows open on the dates ``on``, tried in
    order: an input is decided at the first date where a row names it (one instrument: resolved;
    several: ``AmbiguousInstrumentError`` with its candidates). None at any date: unknown."""
    dates = [on] if isinstance(on, date) else list(on)
    rows: list[dict[str, Any]] = []
    instruments: set[str] = set()
    if identifiers.num_rows:
        rows = (
            latest(identifiers, INSTRUMENT_IDENTIFIERS.natural_key)
            .select(["instrument_id", "id_scheme", "id_value", "valid_date", "valid_to"])
            .to_pylist()
        )
        instruments = {r["instrument_id"] for r in rows}
    labelled = [r for r in rows if r["id_scheme"] in LABEL_SCHEMES]

    def known_on(day: date) -> dict[tuple[str, str], set[str]]:
        known: dict[tuple[str, str], set[str]] = {}
        for r in labelled:
            if r["valid_date"] > day or (r["valid_to"] is not None and r["valid_to"] <= day):
                continue
            value = r["id_value"].upper() if r["id_scheme"] != "cik" else r["id_value"]
            known.setdefault((r["id_scheme"], value), set()).add(r["instrument_id"])
        return known

    by_date = [known_on(d) for d in dict.fromkeys(dates)]
    out: dict[str, str] = {}
    unknown: list[str] = []
    ambiguous: dict[str, set[str]] = {}
    for label in labels:
        if label.startswith("mof:"):
            if label in instruments:
                out[label] = label
            else:
                unknown.append(label)
            continue
        for known in by_date:
            found = set().union(*(known.get(k, set()) for k in _normalised(label)))
            if len(found) == 1:
                out[label] = found.pop()
                break
            if found:
                ambiguous[label] = found
                break
        else:
            unknown.append(label)
    if ambiguous:
        raise AmbiguousInstrumentError(
            list(ambiguous), {k: _candidates(rows, v) for k, v in ambiguous.items()}
        )
    if unknown:
        when = ", ".join(d.isoformat() for d in dict.fromkeys(dates))
        raise UnknownInstrumentError(unknown, f"no identifier readable here names them on {when}")
    return out


def _candidates(rows: list[dict[str, Any]], instruments: set[str]) -> list[Candidate]:
    """What tells each instrument apart, from the latest identifier rows (open ones preferred)."""

    def pick(inst: str, scheme: str, test=lambda v: True) -> list[str]:
        mine = [
            r
            for r in rows
            if r["instrument_id"] == inst
            and r["id_scheme"] == scheme
            and test(r["id_value"])
            and (r["valid_to"] is None or r["valid_to"] > r["valid_date"])
        ]
        mine.sort(key=lambda r: (r["valid_to"] is not None, -r["valid_date"].toordinal()))
        return list(dict.fromkeys(r["id_value"] for r in mine))

    out = []
    for inst in sorted(instruments):
        spans = [r for r in rows if r["instrument_id"] == inst and r["id_scheme"] == "source_symbol"
                 and (r["valid_to"] is None or r["valid_to"] > r["valid_date"])]  # fmt: skip
        ends = [r["valid_to"] for r in spans]
        name, isin, composite = (
            pick(inst, s)[:1] for s in ("export_name", "isin", "composite_figi")
        )
        out.append(Candidate(
            instrument_id=inst,
            tickers=tuple(pick(inst, "ticker", lambda v: " " in v.strip())),
            name=name[0] if name else None,
            isin=isin[0] if isin else None,
            composite_figi=composite[0] if composite else None,
            first=min((r["valid_date"] for r in spans), default=None),
            last=None if not spans or None in ends else max(ends),
        ))  # fmt: skip
    return out


def _read(
    store: Any,
    contract: Contract,
    at: datetime,
    filters: dict[str, list[str]] | None = None,
) -> pa.Table:
    """``contract``'s rows as known at ``at`` (only those ``filters`` select), every source."""
    from open_data_store.reader.api import UnknownDataset

    name = contract.table_name
    try:
        published = store.is_published(name)
    except UnknownDataset:
        published = False
    if not published:
        return contract.schema.empty_table()
    table = store.read_asof(name, at, filters=filters)
    # a table published under an earlier MINOR lacks the nullable columns appended since (prices
    # volume_exact before the first 1.2.0 row): null-filled, as open-data-store's reader does
    for col in contract.columns:
        if col.name not in table.column_names:
            if not col.nullable:
                raise ValueError(
                    f"{name}: required column {col.name!r} of contract {contract.name} "
                    f"{contract.version} is missing from the published table"
                )
            table = table.append_column(
                pa.field(col.name, col.type, nullable=True), pa.nulls(table.num_rows, col.type)
            )
    return table.select(contract.schema.names).cast(contract.schema)


def _server(
    labels: list[str],
    start: date,
    end: date,
    source: str | None,
    adjust: str,
    as_of: datetime,
    mic: str,
    store: Any,
    order: tuple[str, ...] = (),
    actions_from: str = "winning_source",
) -> pa.Table:
    own = store is None
    if own:
        from open_data_store.reader import Store

        store = Store.open()
    try:
        # the mapping first (read latest, spec 9.3), then only the requested series' facts
        now = datetime.now(UTC)
        identifiers = _read(store, INSTRUMENT_IDENTIFIERS, now)
        # the requested range first (who held the label then: a reused ticker names its holder of
        # that time), then today (a live listing whose labels start at its export date)
        named = _resolve_inputs(labels, identifiers, (end, start, now.date()))
        series = _series_of(identifiers, set(named.values()))
        tokens = set().union(*series.values())
        # the declarations as stored now (call time), plus the codes these series carry
        present = describe_sources(store, present=sorted({_code(t) for t in tokens}))
        unknown = [c for c in ((source,) if source else order) if c not in present]
        if unknown:
            raise UnknownSourceError(unknown)
        if source is not None:
            precedence: tuple[str, ...] = (source,)
            tokens = {t for t in tokens if _code(t) == source}
        else:
            _check_files(series, present, order)
            precedence = effective_precedence(order, present, allowed_adapters())
        filters = None
        if tokens:
            parts = [t.partition(":") for t in tokens]
            filters = {
                "source_code": sorted({p[0] for p in parts}),
                "source_symbol": sorted({p[2] for p in parts}),
            }
        prices_in = _facts(store, PRICES, as_of, filters, tokens)
        actions_in = None
        if adjust != "raw":
            actions_in = _facts(store, CORPORATE_ACTIONS, as_of, filters, tokens)
    finally:
        if own:
            store.close()
    wanted = pa.array(sorted(set(named.values())), pa.string())

    def requested(table: pa.Table) -> pa.Table:
        # a series reused by another instrument on other dates resolves to it there: keep
        # only the requested instruments
        return table.filter(pc.is_in(table["instrument_id"], value_set=wanted))

    Resolved = tuple[pa.Table, pa.Table | None, list[tuple[str, date, date]]]

    def resolved_for(tokens: set[str]) -> Resolved:
        rp = resolve_prices(
            _of_series(prices_in, tokens), identifiers, as_of=as_of, precedence=precedence
        )
        if actions_in is None:
            return requested(rp), None, []
        mine = _of_series(actions_in, tokens)
        if actions_from == "any":  # every source's actions, resolved in the same precedence
            ra = resolve_actions(mine, identifiers, as_of=as_of, precedence=precedence)
            return requested(rp), requested(ra), []
        held = set(mine["source_code"].to_pylist())
        # each source's actions resolved on their own, then kept on that source's sessions
        ra = [
            resolve_actions(mine, identifiers, as_of=as_of, precedence=(code,))
            for code in precedence
            if code in held
        ]
        if not ra:  # no action at all: the recipe's empty output gives the schema
            ra = [resolve_actions(mine, identifiers, as_of=as_of, precedence=precedence)]
        rp = requested(rp)
        return (rp, *_on_own_sessions(requested(pa.concat_tables(ra)), rp))

    try:
        resolved, actions, dropped = resolved_for(set().union(*series.values()))
    except ValueError:
        # name the caller's inputs only: the recipe's message names other series
        clashing = []
        for label, inst in named.items():
            try:
                resolved_for(series[inst])
            except ValueError:
                clashing.append(label)
        raise ApiError(
            f"conflicting series of one source for {clashing[:_MAX_LISTED]} on one session; "
            "pass source= to choose another source, or precedence= to order them"
        ) from None
    if source is not None:
        window = _in_range(resolved, "session_date", start, end)
        have = set(window["instrument_id"].to_pylist())
        empty = [label for label, inst in named.items() if inst not in have]
        if empty:
            raise NoDataError(
                f"no {source} prices for {empty[:_MAX_LISTED]} between {start.isoformat()} "
                f"and {end.isoformat()}: try another source, or none to take every one in order",
                empty,
            )
    if adjust == "raw":
        return _raw(resolved, start, end).cast(RAW_SERVER_SCHEMA)
    assert actions is not None
    out = _total_return(resolved, actions, start, end, mic, dropped)
    return out.cast(TOTAL_RETURN_SERVER_SCHEMA)


def _facts(
    store: Any,
    contract: Contract,
    as_of: datetime,
    filters: dict[str, list[str]] | None,
    tokens: set[str],
) -> pa.Table:
    """The rows of ``tokens``' series as known at ``as_of`` (none read without a series)."""
    if not tokens:
        return contract.schema.empty_table()
    table = _read(store, contract, as_of, filters)
    return _of_series(table, tokens)


def _on_own_sessions(
    actions: pa.Table, resolved: pa.Table
) -> tuple[pa.Table, list[tuple[str, date, date]]]:
    """The ``actions`` whose source is that of the price row they are placed on (the first
    valid price at or after the ex-date: ``total_return``'s placement), and the dropped
    others' (instrument_id, ex_date, session they fell on); an action with no valid price at
    or after it is dropped silently (it falls on no session). Sources differ in their
    corporate-action conventions (spec G5: ``factor_ex``, gross/net): a source's actions never
    adjust another source's closes."""
    sessions_of: dict[str, list[tuple[date, str]]] = {}
    for r in resolved.select(["instrument_id", "session_date", "close", "source_code"]).to_pylist():
        if r["close"] is not None and math.isfinite(r["close"]) and r["close"] > 0:
            sessions_of.setdefault(r["instrument_id"], []).append(
                (r["session_date"], r["source_code"])
            )
    for rows in sessions_of.values():
        rows.sort()
    keep = []
    dropped: list[tuple[str, date, date]] = []
    for r in actions.select(["instrument_id", "ex_date", "source_code"]).to_pylist():
        rows = sessions_of.get(r["instrument_id"], [])
        at = bisect.bisect_left(rows, (r["ex_date"], ""))
        keep.append(at < len(rows) and rows[at][1] == r["source_code"])
        if at < len(rows) and not keep[-1]:
            dropped.append((r["instrument_id"], r["ex_date"], rows[at][0]))
    out = actions.filter(pa.array(keep, pa.bool_()))
    order = ("instrument_id", "ex_date", "action_type", "action_seq")
    return out.sort_by([(c, "ascending") for c in order]), dropped


def _code(token: str) -> str:
    return token.partition(":")[0]


def _check_files(
    series: Mapping[str, set[str]],
    present: Mapping[str, SourceInfo | None],
    given: Sequence[str],
) -> None:
    """``AmbiguousSourceError`` when two or more file sources ``given`` leaves out hold series
    of one requested instrument (no silent pick between two histories)."""
    clash: set[str] = set()
    for tokens in series.values():
        files = {c for c in map(_code, tokens) if c not in given and _is_file(present.get(c))}
        if len(files) > 1:
            clash |= files
    if clash:
        raise AmbiguousSourceError(clash)


def _series_of(identifiers: pa.Table, instruments: set[str]) -> dict[str, set[str]]:
    """instrument_id -> its ``<source_code>:<symbol>`` series (mapping rows, read latest; an
    empty window, ``valid_to <= valid_date``, maps nothing: a series moved to another
    instrument is not this one's)."""
    out: dict[str, set[str]] = {i: set() for i in instruments}
    if not identifiers.num_rows:
        return out
    rows = latest(identifiers, INSTRUMENT_IDENTIFIERS.natural_key)
    rows = rows.filter(pc.equal(rows["id_scheme"], "source_symbol"))
    for r in rows.select(["instrument_id", "id_value", "valid_date", "valid_to"]).to_pylist():
        if r["valid_to"] is not None and r["valid_to"] <= r["valid_date"]:
            continue
        if r["instrument_id"] in out:
            out[r["instrument_id"]].add(r["id_value"])
    return out


def _of_series(table: pa.Table, tokens: set[str]) -> pa.Table:
    """The rows of ``table`` (source_code, source_symbol) belonging to ``tokens``."""
    token = pc.binary_join_element_wise(table["source_code"], table["source_symbol"], ":")
    return table.filter(pc.is_in(token, value_set=pa.array(sorted(tokens), pa.string())))


# --- what a store holds ------------------------------------------------------------------------

PRICE_SPANS_SCHEMA = pa.schema(
    [
        ("input", pa.string()),
        ("instrument_id", pa.string()),
        ("source_code", pa.string()),
        ("first_session", pa.date32()),
        ("last_session", pa.date32()),
    ]
)


def price_spans(
    instruments: Sequence[str], *, store: Any, as_of: datetime | None = None
) -> pa.Table:
    """Which sources of ``store`` hold prices of each input, and their first and last session
    (``PRICE_SPANS_SCHEMA``, in the order of the inputs, then of the source codes).

    ``first_session`` is the first session *with a price in that source*, known at ``as_of``
    (tz-aware, default now): not the instrument's launch. Inputs are named as for ``prices``, on
    today's mapping; one that names nothing, or several instruments, has no row. The rows are
    read as ``prices`` reads them (a reused symbol counts only on the dates it names the
    instrument); a source whose own series disagree on a session, which ``prices`` refuses, has a
    row without dates."""
    labels, at, now = _inputs(instruments), _aware(as_of), datetime.now(UTC)
    identifiers = _read(store, INSTRUMENT_IDENTIFIERS, now)
    named: dict[str, str] = {}
    pending = labels
    while pending and not named:
        try:
            named = _resolve_inputs(pending, identifiers, now.date())
        except (UnknownInstrumentError, AmbiguousInstrumentError) as exc:
            pending = [label for label in pending if label not in exc.inputs]
    series = _series_of(identifiers, set(named.values()))
    by_source: dict[str, dict[str, set[str]]] = {}  # source -> instrument -> its series
    for inst, tokens in series.items():
        for token in tokens:
            by_source.setdefault(_code(token), {}).setdefault(inst, set()).add(token)
    spans: dict[tuple[str, str], tuple[date | None, date | None]] = {}
    for source, held in by_source.items():
        tokens = set().union(*held.values())
        symbols = sorted(t.partition(":")[2] for t in tokens)
        filters = {"source_code": [source], "source_symbol": symbols}
        rows = _facts(store, PRICES, at, filters, tokens)

        def span(tokens: set[str], rows=rows, source=source) -> dict[str, tuple[date, date]]:
            resolved = resolve_prices(
                _of_series(rows, tokens), identifiers, as_of=at, precedence=(source,)
            )
            ends = resolved.group_by("instrument_id").aggregate(
                [("session_date", "min"), ("session_date", "max")]
            )
            return {
                r["instrument_id"]: (r["session_date_min"], r["session_date_max"])
                for r in ends.to_pylist()
            }

        try:
            found = span(tokens)
            spans.update({(i, source): found[i] for i in held if i in found})
        except ValueError:  # some series disagree: find whose, the others keep their dates
            for inst, own in held.items():
                try:
                    if inst in (found := span(own)):
                        spans[inst, source] = found[inst]
                except ValueError:
                    spans[inst, source] = (None, None)
    out = [
        (label, named[label], source, *spans[named[label], source])
        for label in labels
        if label in named
        for source in sorted(by_source)
        if (named[label], source) in spans
    ]
    return pa.Table.from_pylist(
        [dict(zip(PRICE_SPANS_SCHEMA.names, r, strict=True)) for r in out],
        schema=PRICE_SPANS_SCHEMA,
    )


# --- shared ------------------------------------------------------------------------------------


def _in_range(table: pa.Table, column: str, start: date, end: date) -> pa.Table:
    day = table[column]
    keep = pc.and_(
        pc.greater_equal(day, pa.scalar(start, pa.date32())),
        pc.less_equal(day, pa.scalar(end, pa.date32())),
    )
    return table.filter(keep)


def _sorted(table: pa.Table) -> pa.Table:
    return table.sort_by([("instrument_id", "ascending"), ("session_date", "ascending")])


def _raw(resolved: pa.Table, start: date, end: date) -> pa.Table:
    out = _in_range(resolved, "session_date", start, end)
    return _sorted(out.select(["instrument_id", *(f.name for f in _RAW)]))


def _total_return(
    resolved: pa.Table,
    actions: pa.Table,
    start: date,
    end: date,
    mic: str,
    dropped: Iterable[tuple[str, date, date]] = (),
) -> pa.Table:
    """The recipe over ``start``..``end``: based 1.0 on the first valid price of the range.
    ``dropped``: (instrument_id, ex_date, session) of actions of another source left out; each
    such session of the range (ex-date in the range) gets ``ACTION_OF_OTHER_SOURCE_DROPPED`` in
    its ``flags`` (comma-joined, sorted, like the recipe's)."""
    window = _in_range(resolved, "session_date", start, end)
    acts = _in_range(actions, "ex_date", start, end)
    out = _sorted(total_return(window, acts, sessions(mic, start, end)))
    marked = {(i, s) for i, ex, s in dropped if start <= ex <= end}
    if not marked:
        return out
    keys = zip(out["instrument_id"].to_pylist(), out["session_date"].to_pylist(), strict=True)
    flags = []
    for key, f in zip(keys, out["flags"].to_pylist(), strict=True):
        if key in marked:
            f = ",".join(sorted({*(f.split(",") if f else ()), ACTION_OF_OTHER_SOURCE_DROPPED}))
        flags.append(f)
    i = out.schema.get_field_index("flags")
    return out.set_column(i, out.schema.field(i), pa.array(flags, pa.string()))
