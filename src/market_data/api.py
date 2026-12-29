"""Python API: daily prices for a few instruments, raw or as a total-return index (spec §10).

``prices(instruments, start, end, ...)`` is the one code path the MCP tool ``market_prices`` and a
notebook call; the profile is configuration. ``price_history(instruments, start, end, ...)``
reads the same rows the same way and returns what a backtest needs to rebuild them: raw closes with
the instant each was known, and the splits and dividends themselves.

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
    (``mof:...``), resolved through the latest mapping (spec §9.3), whatever ``as_of``: the
    identifier rows open at ``end``, else at ``start``, else today, else those open on any day
    between ``start`` and ``end`` (one instrument, or an ``AmbiguousInstrumentError``). A ticker
    that neither ``end`` nor ``start`` names, that one company held inside the range and another
    holds today, names both: that error too, never today's holder in silence.
    ``source`` reads that one source only. Otherwise the first source with a row wins per
    instrument and session, in ``effective_precedence`` order: the codes of ``precedence``
    first, then the file sources (``origin == "file"`` in the store's ``sources`` declarations:
    the long history), then the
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

import numpy as np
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

from market_data._calendars import NEXT_SESSION_MARGIN, action_known_at, actions_calendar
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
    "HISTORY_ACTIONS_SCHEMA",
    "HISTORY_LEFT_OUT_SCHEMA",
    "HISTORY_PRICES_SCHEMA",
    "PriceHistory",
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
    "price_history",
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
_KNOWN_AT = pa.field("known_at", PRICES.schema.field("known_at").type)
_REPAIRED_AT = pa.field("repaired_at", _KNOWN_AT.type)  # null: the value is the source's
HISTORY_PRICES_SCHEMA = pa.schema(
    [
        _ID,
        _INPUT,
        pa.field("session_date", pa.date32()),
        pa.field("close", pa.float64()),
        pa.field("currency", pa.string()),
        pa.field("source_code", pa.string()),
        _KNOWN_AT,
        _REPAIRED_AT,
    ]
)
HISTORY_ACTIONS_SCHEMA = pa.schema(
    [
        _ID,
        _INPUT,
        pa.field("ex_date", pa.date32()),
        pa.field("kind", pa.string()),
        pa.field("value", pa.float64()),
        pa.field("currency", pa.string()),
        pa.field("source_code", pa.string()),
        _KNOWN_AT,
        pa.field("amount_basis", pa.string()),
        _REPAIRED_AT,
    ]
)
HISTORY_LEFT_OUT_SCHEMA = pa.schema(
    [
        _ID,
        _INPUT,
        pa.field("ex_date", pa.date32()),
        pa.field("action_type", pa.string()),
        pa.field("source_code", pa.string()),
        pa.field("reason", pa.string()),
        _REPAIRED_AT,
    ]
)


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
    labels, at, order = _request(instruments, start, end, profile, as_of, precedence, actions_from)
    with_actions = adjust != "raw"
    if profile == "none":
        found = _live(labels, start, end, source, with_actions, at, mic, api_key, adapter)
    else:
        found = _server(
            labels, start, end, source, with_actions, at, mic, store, order, actions_from
        )
    if found.actions is None:
        out = _raw(found.prices, start, end)
        schemas = (RAW_LIVE_SCHEMA, RAW_SERVER_SCHEMA)
    else:
        out = _total_return(found.prices, found.actions, start, end, mic, found.dropped)
        schemas = (TOTAL_RETURN_LIVE_SCHEMA, TOTAL_RETURN_SERVER_SCHEMA)
    if profile == "none":
        return _with_input(out, {i: label for label, i in found.named.items()}, schemas[0])
    return out.cast(schemas[1])


@dataclass(frozen=True)
class PriceHistory:
    """What ``price_history`` returns. ``prices`` (``HISTORY_PRICES_SCHEMA``): one row per input
    and session. ``actions`` (``HISTORY_ACTIONS_SCHEMA``): the splits and dividends to apply to
    them. ``left_out`` (``HISTORY_LEFT_OUT_SCHEMA``): the actions of the range that are not in
    ``actions``, and why; empty when nothing was left out. ``missing``: the inputs, as the caller
    wrote them, without a row in ``prices``. ``repaired``: how many rows of each table hold a value
    ``market-data repair`` wrote (their ``repaired_at`` is not null)."""

    prices: pa.Table
    actions: pa.Table
    left_out: pa.Table
    missing: tuple[str, ...] = ()

    @property
    def repaired(self) -> dict[str, int]:
        tables = {"prices": self.prices, "actions": self.actions, "left_out": self.left_out}
        return {k: t.num_rows - t["repaired_at"].null_count for k, t in tables.items()}


def price_history(
    instruments: Sequence[str],
    start: date,
    end: date,
    *,
    source: str | None = None,
    profile: Literal["none", "server"] = "none",
    store: Any = None,
    api_key: str | Secret | None = None,
    as_of: datetime | None = None,
    mic: str = DEFAULT_MIC,
    adapter: Adapter | None = None,
    precedence: Sequence[str] | None = None,
    actions_from: Literal["winning_source", "any"] = "winning_source",
) -> PriceHistory:
    """The raw closes of ``instruments`` from ``start`` to ``end`` (inclusive) with the instant each
    became known, and the splits and dividends to apply to them. Same arguments, same sources in the
    same order and same errors as ``prices`` (which says nothing of a stored instrument without a
    row in the range: here it is in ``missing``); the total-return recipe on ``prices`` and
    ``actions`` gives ``prices(adjust="total_return")`` (unlike it, ``prices`` here keeps a close
    that is not finite and positive, as ``adjust="raw"`` does). One exception: on a session where
    the price currency changes, ``prices(adjust="total_return")`` counts a return of 0 and a return
    rebuilt from these closes does not, so the two levels differ from that session on.

    Both profiles carry ``input``. Two inputs that name one instrument each have their rows: the key
    is (``input``, ``session_date``). Rows are sorted by instrument, input and date.

    ``known_at`` (UTC)
        Since when the row's content was known without interruption, by market-data's dates. A
        price: its session's close, or for a close that replaced an earlier one, the instant the new
        one was collected. An action: the end of its announcement day when that is before the
        ex-date's open, else that open (the next session's when the ex-date is none), never later
        than the fetch that first saw it; a changed one, the instant the change was collected. Only
        what a return uses counts as a change (close and currency; amount, currency, ratios and
        share basis): a revised volume or pay date moves no date, and a value changed then changed
        back is known from the last change. A dividend filed per old share is stated per new one, so
        it is known no earlier than the split of its ex-date. There is one row per session, the
        latest known at ``as_of``: a close corrected years later carries the date of the correction,
        and only an earlier ``as_of`` gives the value it replaced. With ``profile="none"``
        everything is fetched now: the rows are today's version of the past, dated by these rules,
        and past corrections do not show. When two series of one source hold the same value, the
        earliest date.

    ``repaired_at`` (UTC, null when the source's own value is returned)
        When ``market-data repair`` wrote the value returned. A repair moves no ``known_at``: the
        row keeps the date it had just before (its session's close, or the source's last
        correction). An action a repair added has the date of one first seen late, the ex-date's
        open on the calendar of ``mic``: the store does not say the exchange, so pass the right one
        for shares listed elsewhere; when that calendar does not reach the ex-date, the instant of
        the repair. So a backtest that honours ``known_at`` uses the repaired value from that day
        on: say so, with ``PriceHistory.repaired``. An ``as_of`` before ``repaired_at`` gives the
        old value. After a repair, a value the source had not sent just before is its correction,
        dated when collected; its old value sent again corrects nothing, and has its first date.

    ``actions``, one row per action (one ex-date may have several)
        ``split`` (splits, stock dividends): ``value`` is new shares per old share, 2.0 for a 2:1
        split and 0.1 for a 1:10 reverse split; ``currency`` is null. ``dividend`` (regular and
        special cash dividends, return of capital, the value of a spin-off): ``value`` is the cash
        paid per share, gross or net as the source filed it (``amount_basis``, null when it does not
        say), in ``currency``, counted in the shares held *after* a split of the same ex-date. So a
        holder of one share on the day before has ``split`` shares and receives
        ``split * dividend``. ``ex_date`` is the source's, not moved to a session. Dividends
        of one date add up; splits multiply. An action on or before the first valid close of the
        range, or after its last one, is listed but enters no return. (With
        ``actions_from="winning_source"``, one after the instrument's last known price is in no
        table: no source holds a price there.) A source
        that moves an ex-date leaves both the old action and the new one, as in the total return of
        ``prices``. An action announced before its ex-date is not returned while ``as_of`` is before
        that date, even once its ``known_at`` has passed.

    Two sources need care. Tiingo's split is its price factor, which may include distributions: it
    is given as is. Massive's actions are whole-market lists: a live call pages through every
    dividend and split of the range (slow at the free plan's 5 requests a minute).

    ``left_out``
        Actions the total return does not apply either, with its flag as ``reason``:
        ``action_of_other_source_dropped`` (see ``actions_from``), ``action_invalid`` (no usable
        ratio or amount, or a dividend on the day of a split whose share basis the source does not
        say), ``currency_mismatch`` (with the price it falls on), ``spin_off_unvalued``,
        ``rights_unvalued``. A split among them leaves a false jump in the closes: read this table
        before trusting a return. ``repaired_at`` as above: not null when a repair wrote the
        action's own content, for instance took away the amount of a spin-off."""
    labels, at, order = _request(instruments, start, end, profile, as_of, precedence, actions_from)
    if profile == "none":
        found = _live(labels, start, end, source, True, at, mic, api_key, adapter)
    else:
        found = _server(
            labels, start, end, source, True, at, mic, store, order, actions_from, vintages=True
        )
    return _history(found, start, end, at, mic)


def _request(
    instruments: Sequence[str],
    start: date,
    end: date,
    profile: str,
    as_of: datetime | None,
    precedence: Sequence[str] | None,
    actions_from: str,
) -> tuple[list[str], datetime, tuple[str, ...]]:
    """The checked arguments ``prices`` and ``price_history`` share: inputs, as-of, precedence."""
    if profile not in _PROFILES:
        raise ValueError(f"profile must be one of {_PROFILES}, got {profile!r}")
    if start > end:
        raise ValueError(f"start {start.isoformat()} is after end {end.isoformat()}")
    if actions_from not in _ACTIONS_FROM:
        raise ValueError(f"actions_from must be one of {_ACTIONS_FROM}, got {actions_from!r}")
    labels = _inputs(instruments)
    at = _aware(as_of)
    order = _precedence(precedence)
    if profile == "none" and order:
        raise ValueError("precedence applies to the server profile only (one live source)")
    return labels, at, order


@dataclass(frozen=True)
class _Found:
    """The resolved tables of a request (before the range is cut) and the rows they come from."""

    named: dict[str, str]  # input -> instrument_id
    identifiers: pa.Table
    price_facts: pa.Table  # every version of each row for a price history, else the latest
    prices: pa.Table
    action_facts: pa.Table | None = None  # None: actions not asked for
    actions: pa.Table | None = None
    others: pa.Table | None = None  # the actions of another source, left out
    dropped: Sequence[tuple[str, date, date]] = ()  # theirs: (instrument_id, ex-date, session)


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
    with_actions: bool,
    as_of: datetime,
    mic: str,
    api_key: str | Secret | None,
    adapter: Adapter | None,
) -> _Found:
    if adapter is None:
        code = source or DEFAULT_LIVE_SOURCE
        if code not in LIVE_SOURCES:
            raise ValueError(f"source must be one of {LIVE_SOURCES} in profile 'none'")
        live = _live_adapter(code, api_key)
        try:
            return _live_with(live, symbols, start, end, with_actions, as_of, mic)
        finally:
            live.close()  # type: ignore[attr-defined]
    if source is not None and source != adapter.source_code:
        raise ValueError(f"source {source!r} does not match the adapter's {adapter.source_code!r}")
    return _live_with(adapter, symbols, start, end, with_actions, as_of, mic)


def _live_with(
    adapter: Adapter,
    symbols: list[str],
    start: date,
    end: date,
    with_actions: bool,
    as_of: datetime,
    mic: str,
) -> _Found:
    code = adapter.source_code
    memory = MemoryArchive()
    for result in adapter.fetch("prices", symbols, start, end):
        memory.put(result)
    if with_actions and getattr(adapter, "actions_fetch_kind", "actions") == "actions":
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
    named = {s: f"{LIVE_PREFIX}{code}:{s}" for s in symbols}
    if not with_actions:
        return _Found(named, identifiers, built, resolved)
    facts = build_actions(memory, adapter, symbols, mic=mic).table  # type: ignore[arg-type]
    actions = resolve_actions(facts, identifiers, as_of=as_of, precedence=())
    return _Found(named, identifiers, built, resolved, facts, actions)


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
    labels: list[str],
    identifiers: pa.Table,
    on: date | Sequence[date],
    within: tuple[date, date] | None = None,
) -> dict[str, str]:
    """input -> instrument_id, through the identifier rows open on the dates ``on``, tried in
    order: an input is decided at the first date where a row names it (one instrument: resolved;
    several: ``AmbiguousInstrumentError`` with its candidates). None at any date: the rows open on
    some day of ``within`` (first and last day, both included), by the same rule; else unknown.
    A ticker passes from one company to another: its holders ``within`` are read with the last date,
    so one instrument then and another on that date are two. The other labels name one issuer."""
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

    def known_on(first: date, last: date) -> dict[tuple[str, str], set[str]]:
        known: dict[tuple[str, str], set[str]] = {}
        for r in labelled:
            opened, closed = r["valid_date"], r["valid_to"]  # closed: the first day it is not valid
            if opened > last or (closed is not None and closed <= max(first, opened)):
                continue
            value = r["id_value"].upper() if r["id_scheme"] != "cik" else r["id_value"]
            known.setdefault((r["id_scheme"], value), set()).add(r["instrument_id"])
        return known

    by_date = {d: known_on(d, d) for d in dict.fromkeys(dates)}
    steps = [[by_date[d]] for d in dates]
    if within is not None:
        inside = known_on(*within)
        steps[-1].append({k: v for k, v in inside.items() if k[0] == "ticker"})
        steps.append([inside])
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
        for step in steps:
            found = set().union(*(k.get(v, set()) for k in step for v in _normalised(label)))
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
        if within is not None:
            when += f", nor on a day from {within[0].isoformat()} to {within[1].isoformat()}"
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
    *,
    vintages: bool = False,
) -> pa.Table:
    """``contract``'s rows as known at ``at`` (only those ``filters`` select), every source; with
    ``vintages``, every version known by then of each row instead of the latest, and whether a
    repair wrote it (``_REPAIRED``)."""
    from open_data_store.reader.api import UnknownDataset

    name = contract.table_name
    try:
        published = store.is_published(name)
    except UnknownDataset:
        published = False
    if not published:
        return contract.schema.empty_table()
    more = {"vintages": True} if vintages else {}
    table = store.read_asof(name, at, filters=filters, **more)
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
    out = table.select(contract.schema.names).cast(contract.schema)
    if not vintages:
        return out
    # read after the rows, whose batches are in the ledger since their own publication
    repairs = store.con.cursor().execute(
        "SELECT batch_id FROM lake.ref.batches WHERE producer = ?", [REPAIR_PRODUCER]
    )
    ids = pa.array([r[0] for r in repairs.fetchall()], pa.string())
    return out.append_column(_REPAIRED, pc.is_in(table["batch_id"].cast(pa.string()), ids))


def _server(
    labels: list[str],
    start: date,
    end: date,
    source: str | None,
    with_actions: bool,
    as_of: datetime,
    mic: str,
    store: Any,
    order: tuple[str, ...] = (),
    actions_from: str = "winning_source",
    *,
    vintages: bool = False,
) -> _Found:
    own = store is None
    if own:
        from open_data_store.reader import Store

        store = Store.open()
    try:
        # the mapping first (read latest, spec 9.3), then only the requested series' facts
        now = datetime.now(UTC)
        identifiers = _read(store, INSTRUMENT_IDENTIFIERS, now)
        # the requested range first (who held the label then: a reused ticker names its holder of
        # that time), then today (a live listing whose labels start at its export date), then any
        # day of the range (a company listed and delisted inside it); a ticker's holders inside the
        # range are read with today's: never one of two companies in silence
        named = _resolve_inputs(labels, identifiers, (end, start, now.date()), (start, end))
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
        prices_in = _facts(store, PRICES, as_of, filters, tokens, vintages=vintages)
        actions_in = None
        if with_actions:
            actions_in = _facts(store, CORPORATE_ACTIONS, as_of, filters, tokens, vintages=vintages)
    finally:
        if own:
            store.close()
    wanted = pa.array(sorted(set(named.values())), pa.string())

    def requested(table: pa.Table) -> pa.Table:
        # a series reused by another instrument on other dates resolves to it there: keep
        # only the requested instruments
        return table.filter(pc.is_in(table["instrument_id"], value_set=wanted))

    Resolved = tuple[pa.Table, pa.Table | None, pa.Table | None, list[tuple[str, date, date]]]

    def resolved_for(tokens: set[str]) -> Resolved:
        rp = resolve_prices(
            _of_series(prices_in, tokens), identifiers, as_of=as_of, precedence=precedence
        )
        if actions_in is None:
            return requested(rp), None, None, []
        mine = _of_series(actions_in, tokens)
        if actions_from == "any":  # every source's actions, resolved in the same precedence
            ra = resolve_actions(mine, identifiers, as_of=as_of, precedence=precedence)
            return requested(rp), requested(ra), None, []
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
        resolved, actions, others, dropped = resolved_for(set().union(*series.values()))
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
    return _Found(named, identifiers, prices_in, resolved, actions_in, actions, others, dropped)


def _facts(
    store: Any,
    contract: Contract,
    as_of: datetime,
    filters: dict[str, list[str]] | None,
    tokens: set[str],
    *,
    vintages: bool = False,
) -> pa.Table:
    """The rows of ``tokens``' series as known at ``as_of`` (none read without a series); see
    ``_read`` for ``vintages``."""
    if not tokens:
        return contract.schema.empty_table()
    table = _read(store, contract, as_of, filters, vintages=vintages)
    return _of_series(table, tokens)


def _on_own_sessions(
    actions: pa.Table, resolved: pa.Table
) -> tuple[pa.Table, pa.Table, list[tuple[str, date, date]]]:
    """The ``actions`` whose source is that of the price row they are placed on (the first
    valid price at or after the ex-date: ``total_return``'s placement), the dropped others, and
    their (instrument_id, ex_date, session they fell on); an action with no valid price at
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
    keep, other = [], []
    dropped: list[tuple[str, date, date]] = []
    for r in actions.select(["instrument_id", "ex_date", "source_code"]).to_pylist():
        rows = sessions_of.get(r["instrument_id"], [])
        at = bisect.bisect_left(rows, (r["ex_date"], ""))
        keep.append(at < len(rows) and rows[at][1] == r["source_code"])
        other.append(at < len(rows) and not keep[-1])
        if other[-1]:
            dropped.append((r["instrument_id"], r["ex_date"], rows[at][0]))
    out = actions.filter(pa.array(keep, pa.bool_()))
    order = ("instrument_id", "ex_date", "action_type", "action_seq")
    others = actions.filter(pa.array(other, pa.bool_()))
    return out.sort_by([(c, "ascending") for c in order]), others, dropped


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


# --- price history -----------------------------------------------------------------------------

# Who writes repairs, in the store's ledger of batches (``repair.command.PRODUCER``, not imported
# here: that module needs a POSIX system). The sure mark of a repaired row: the ``load_time`` basis
# it also carries is open to any producer of prices.
REPAIR_PRODUCER = "market-data-repair"
_REPAIRED = "repaired"  # the column ``_read`` adds to the versions of a store's rows

_SPLIT_TYPES = ("split", "stock_dividend")
# what a return is computed from: a version that differs only elsewhere (volume, pay date) keeps
# the date its content was already known
_PRICE_CONTENT = ("close", "currency")
_ACTION_CONTENT = ("amount", "currency", "ratio_old", "ratio_new", "per_share_basis")


def _history(found: _Found, start: date, end: date, as_of: datetime, mic: str) -> PriceHistory:
    """``PriceHistory`` over ``start``..``end`` from the tables a total return is computed on."""
    assert found.actions is not None and found.action_facts is not None
    closes = _dated(found.prices, found.price_facts, found, as_of, PRICES, _PRICE_CONTENT, mic)
    closes = _in_range(closes, "session_date", start, end)

    def actions_of(table: pa.Table) -> pa.Table:
        dated = _dated(
            table, found.action_facts, found, as_of, CORPORATE_ACTIONS, _ACTION_CONTENT, mic
        )
        return _in_range(dated, "ex_date", start, end)

    applied, left_out = _action_values(actions_of(found.actions), closes)
    if found.others is not None and found.others.num_rows:
        left_out += [
            {**r, "reason": ACTION_OF_OTHER_SOURCE_DROPPED}
            for r in actions_of(found.others).to_pylist()
        ]
    names = pa.table(
        {"input": list(found.named), "instrument_id": list(found.named.values())},
        schema=pa.schema([_INPUT, _ID]),
    )

    def labelled(table: pa.Table, schema: pa.Schema, order: Sequence[str]) -> pa.Table:
        out = table.join(names, "instrument_id", join_type="inner")
        return out.sort_by([(c, "ascending") for c in order]).select(schema.names).cast(schema)

    def rows(values: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
        plain = pa.schema([f for f in schema if f.name != "input"])
        return pa.Table.from_pylist([{n: r[n] for n in plain.names} for r in values], schema=plain)

    by = ("instrument_id", "input")
    priced = set(closes["instrument_id"].to_pylist())
    return PriceHistory(
        missing=tuple(label for label, inst in found.named.items() if inst not in priced),
        prices=labelled(closes, HISTORY_PRICES_SCHEMA, (*by, "session_date")),
        actions=labelled(
            rows(applied, HISTORY_ACTIONS_SCHEMA),
            HISTORY_ACTIONS_SCHEMA,
            (*by, "ex_date", "kind", "source_code", "value"),
        ),
        left_out=labelled(
            rows(left_out, HISTORY_LEFT_OUT_SCHEMA),
            HISTORY_LEFT_OUT_SCHEMA,
            (*by, "ex_date", "action_type", "source_code", "reason"),
        ),
    )


def _dated(
    resolved: pa.Table,
    facts: pa.Table,
    found: _Found,
    as_of: datetime,
    contract: Contract,
    content: Sequence[str],
    mic: str,
) -> pa.Table:
    """``resolved`` (a recipe's output, which drops ``known_at``) with the instant since when each
    of its rows, a version in ``facts``, had its ``content``, and the repair it comes from
    (``_known_since``).

    The recipe is run once more with every (instrument, series) pair as an instrument of its own,
    so its own mapping rules say which series stands behind each row. Two series of one source on
    one date passed the recipe only because their rows are identical: the value was known from the
    earlier ``known_at`` (the source's own row first, when one of the two was repaired)."""
    ids = found.identifiers
    ids = ids.filter(pc.equal(ids["id_scheme"], "source_symbol"))
    known = _known_since(facts, contract.natural_key, content, as_of, mic)
    token = pc.binary_join_element_wise(known["source_code"], known["source_symbol"], ":")
    ids = ids.filter(pc.is_in(ids["id_value"], value_set=pc.unique(token)))
    pair = pc.binary_join_element_wise(ids["instrument_id"], ids["id_value"], "\n")
    pairs = pa.table({"pair": pair, "instrument": ids["instrument_id"], "token": ids["id_value"]})
    pairs = pairs.group_by(["pair", "instrument", "token"]).aggregate([])
    at = ids.schema.get_field_index("instrument_id")
    resolve = resolve_prices if contract is PRICES else resolve_actions
    alone = resolve(
        facts, ids.set_column(at, ids.schema.field(at), pair), as_of=as_of, precedence=()
    )
    day = "session_date" if "session_date" in resolved.column_names else "ex_date"
    extra = [c for c in ("action_type", "action_seq") if c in resolved.column_names]
    alone = alone.select(["instrument_id", day, *extra, "source_code"]).rename_columns(
        ["pair", day, *extra, "source_code"]
    )
    known = known.select(["valid_date", *extra, "known_at", "repaired_at"]).rename_columns(
        [day, *extra, "known_at", "repaired_at"]
    )
    alone = alone.join(pairs, "pair", join_type="inner").join(
        known.append_column("token", token), ["token", day, *extra], join_type="inner"
    )
    key = ["instrument", day, *extra, "source_code"]
    alone = alone.append_column("fixed", pc.is_valid(alone["repaired_at"]))
    alone = alone.sort_by([(c, "ascending") for c in ("known_at", "fixed", "repaired_at")])
    alone = alone.append_column("at", pa.array(np.arange(alone.num_rows)))
    first = alone.take(alone.group_by(key).aggregate([("at", "min")])["at_min"])
    first = first.select([*key, "known_at", "repaired_at"])
    first = first.rename_columns({"instrument": "instrument_id"})
    out = resolved.join(
        first, ["instrument_id", day, *extra, "source_code"], join_type="left outer"
    )
    if out["known_at"].null_count:
        raise ApiError("a resolved row has no known_at: the store changed during the read")
    return out


def _known_since(
    facts: pa.Table, natural_key: Sequence[str], content: Sequence[str], as_of: datetime, mic: str
) -> pa.Table:
    """One row per ``natural_key`` of ``facts`` (every version), with

    - ``known_at``: that of the last version known at ``as_of`` that corrects the ``content``, or of
      the first version: 100, 101, 100 is known from the last change (nulls and NaN are values). A
      correction differs from the version before it and from the source's own version before it: a
      repair is none, nor is the old value the source sends again after one. A repair that comes
      first added its action, dated as one seen late (``_added_known_at``).
    - ``repaired_at``: that of the repair that wrote the content, null when the source did. The
      source's old value sent again after a repair is what it was before."""
    bound = pa.scalar(as_of.astimezone(UTC), facts.schema.field("known_at").type)
    marked = _REPAIRED in facts.column_names  # a live read holds no repair
    announced = ["announce_date"] if "announce_date" in facts.column_names else []
    rows = facts.select(
        [*natural_key, *content, *announced, "known_at", *([_REPAIRED] if marked else [])]
    )
    rows = rows.filter(pc.less_equal(rows["known_at"], bound))
    rows = rows.sort_by([(c, "ascending") for c in (*natural_key, "known_at")])
    n = rows.num_rows
    repaired = rows[_REPAIRED].to_numpy() if marked else np.zeros(n, bool)

    at = np.arange(n)

    def differs(columns: Sequence[str], other: np.ndarray) -> np.ndarray:
        """Whether each row differs from the row ``other`` gives for it (True for -1, none)."""
        out = other < 0
        for c in columns:
            encoded = pc.dictionary_encode(rows[c].combine_chunks(), null_encoding="encode")
            codes = encoded.indices.to_numpy(zero_copy_only=False)
            out |= codes != codes[other]
        return out

    new_key = differs(natural_key, at - 1)
    changed = new_key | differs(content, at - 1)
    # the source's own version before each row, -1 when the key has none
    source = np.maximum.accumulate(np.where(repaired, -1, at))
    source = np.append(-1, source[:-1])[:n]
    source[source < np.maximum.accumulate(np.where(new_key, at, 0))] = -1
    resent = changed & ~repaired & ~differs(content, source)
    last = np.flatnonzero(np.append(new_key[1:], True)[:n])

    def latest_of(mask: np.ndarray) -> np.ndarray:
        """For the last version of each key, the row of the latest version where ``mask``."""
        return np.maximum.accumulate(np.where(mask, at, 0))[last]

    dated = latest_of(new_key | (changed & ~repaired & ~resent))
    # who wrote the content; for a value sent again, who had written it the first time
    writer = np.maximum.accumulate(np.where(changed, at, 0))
    first_time: dict[int, int] = {}
    for i in np.flatnonzero(resent).tolist():
        before = int(writer[source[i]])
        first_time[i] = first_time.get(before, before)
    written = np.array([first_time.get(i, i) for i in writer[last].tolist()], np.int64)
    since = rows["known_at"].take(pa.array(dated, pa.int64()))
    added = np.flatnonzero(repaired[dated])  # only a first version can be a repair there
    if added.size:
        first = rows.take(pa.array(dated[added], pa.int64())).to_pylist()
        instants = since.to_pylist()
        for i, instant in zip(added, _added_known_at(first, mic), strict=True):
            instants[i] = instant
        since = pa.array(instants, since.type)
    repairs = pc.if_else(
        pa.array(repaired[written], pa.bool_()),
        rows["known_at"].take(pa.array(written, pa.int64())),
        pa.scalar(None, rows["known_at"].type),
    )
    out = rows.select(list(natural_key)).take(pa.array(last))
    return out.append_column("known_at", since).append_column("repaired_at", repairs)


def _added_known_at(rows: Sequence[Mapping[str, Any]], mic: str) -> list[datetime]:
    """The ``known_at`` of rows a repair added, by the rule of an action first seen that day: at the
    latest the open of its ex-date (the next session's when it is none) on ``mic``. An ex-date that
    calendar cannot answer for: the repair's own instant, which that rule never goes beyond."""
    from exchange_calendars.errors import CalendarError

    def dated(rows: Sequence[Mapping[str, Any]]) -> list[datetime]:
        cal = actions_calendar(mic, [r["valid_date"] for r in rows], NEXT_SESSION_MARGIN)
        return [
            action_known_at(cal, mic, r["valid_date"], r.get("announce_date"), r["known_at"])[0]
            for r in rows
        ]

    try:
        return dated(rows)
    except (ValueError, CalendarError):  # out of its range, or no such calendar
        if len(rows) == 1:
            return [rows[0]["known_at"]]
        return [instant for r in rows for instant in _added_known_at([r], mic)]


def _action_values(
    actions: pa.Table, closes: pa.Table
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The rows of ``actions`` the total-return recipe applies, as ``kind`` and ``value`` (see
    ``price_history``), and those it does not, with its flag as ``reason``."""
    currency_on: dict[str, list[tuple[date, str]]] = {}
    for r in closes.select(["instrument_id", "session_date", "close", "currency"]).to_pylist():
        if _positive(r["close"]):
            currency_on.setdefault(r["instrument_id"], []).append(
                (r["session_date"], r["currency"])
            )
    for sessions_ in currency_on.values():
        sessions_.sort()
    rows = actions.to_pylist()
    ratio: dict[tuple[str, date], float] = {}  # new shares per old one, over the ex-date's splits
    ratio_known: dict[tuple[str, date], datetime] = {}  # since when that ratio is known
    ratio_repaired: dict[tuple[str, date], datetime | None] = {}  # its last repair, if any
    for r in rows:
        if r["action_type"] in _SPLIT_TYPES and _positive(r["ratio_old"], r["ratio_new"]):
            key = r["instrument_id"], r["ex_date"]
            ratio[key] = ratio.get(key, 1.0) * r["ratio_new"] / r["ratio_old"]
            ratio_known[key] = max(ratio_known.get(key, r["known_at"]), r["known_at"])
            ratio_repaired[key] = _later(ratio_repaired.get(key), r["repaired_at"])
    applied, left_out = [], []
    for r in rows:
        kind, value, reason = "dividend", r["amount"], None
        split = ratio.get((r["instrument_id"], r["ex_date"]))
        priced = currency_on.get(r["instrument_id"], [])
        at = bisect.bisect_left(priced, (r["ex_date"], ""))
        if r["action_type"] in _SPLIT_TYPES:
            kind = "split"
            if _positive(r["ratio_old"], r["ratio_new"]):
                value = r["ratio_new"] / r["ratio_old"]
            else:
                reason = "action_invalid"
        elif r["action_type"] == "rights":
            reason = "rights_unvalued"
        elif r["action_type"] == "spin_off" and value is None:
            reason = "spin_off_unvalued"
        elif not _positive(value):
            reason = "action_invalid"
        elif at < len(priced) and priced[at][1] != r["currency"]:
            reason = "currency_mismatch"
        elif split is not None and r["per_share_basis"] is None:
            reason = "action_invalid"  # per old or per new share: never guessed
        elif split is not None and r["per_share_basis"] == "old_share":
            value /= split  # stated per new share: known once the ratio is
            key = r["instrument_id"], r["ex_date"]
            r["known_at"] = max(r["known_at"], ratio_known[key])
            r["repaired_at"] = _later(r["repaired_at"], ratio_repaired[key])
        if reason is not None:
            left_out.append({**r, "reason": reason})
        else:
            currency = None if kind == "split" else r["currency"]
            applied.append({**r, "kind": kind, "value": value, "currency": currency})
    return applied, left_out


def _later(a: datetime | None, b: datetime | None) -> datetime | None:
    return max((x for x in (a, b) if x is not None), default=None)


def _positive(*values: float | None) -> bool:
    return all(v is not None and math.isfinite(v) and v > 0 for v in values)
