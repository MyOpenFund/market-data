"""The public ETF benchmark catalogue (package data ``data/etf_catalog/<code>.csv``).

``mof_etf_v1``: 120 US-listed ETFs chosen on 2026-12-20 as benchmarks (US-listed, major issuer,
inception before 2017 except XLC, no leveraged, inverse or volatility product, no ETN; per exposure
the leader plus one or two equivalents). An ETF leaves the catalogue by a ``removed`` date on its
row, never by deleting the row (the published membership must end). The file holds public facts
only: tickers, composite FIGIs (OpenFIGI) and classes. ``benchmark_name`` is the index the ETF
tracks **today** (blank when not verified); past index changes are not recorded. The catalogue is an
ex-post choice: its universe starts each ETF at its first price (open-data-store
``catalog_intervals``).

``exposure_groups.csv`` says each exposure group in plain words; ``search_catalog`` finds ETFs by
those words. Group and region codes are never searched: ``developed_ex_us`` would list a fund that
leaves the US out under "US equity".
"""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from importlib import resources

from open_data_store.contracts.standard.market import ASSET_CLASSES, LEGAL_FORMS

__all__ = [
    "CATALOG_CODE",
    "CatalogEntry",
    "CatalogInfo",
    "ExposureGroup",
    "catalog_info",
    "load_catalog",
    "load_exposure_groups",
    "search_catalog",
    "validate_catalog",
]

CATALOG_CODE = "mof_etf_v1"
_DATA_DIR = ("data", "etf_catalog")
_COLUMNS = (
    "ticker",
    "composite_figi",
    "exposure_group",
    "asset_class",
    "region",
    "legal_form",
    "issuer_name",
    "benchmark_name",
    "futures_based",
    "added",
    "removed",
)
EXPOSURE_FILE = "exposure_groups"
_EXPOSURE_COLUMNS = ("exposure_group", "label", "keywords")
_BOOL = {"true": True, "false": False}


@dataclass(frozen=True)
class CatalogEntry:
    ticker: str
    composite_figi: str
    exposure_group: str
    asset_class: str
    region: str
    legal_form: str
    issuer_name: str
    benchmark_name: str | None
    futures_based: bool
    added: date
    removed: date | None = None  # removed from the catalogue (the row stays: never deleted)


@dataclass(frozen=True)
class ExposureGroup:
    code: str
    label: str  # what the ETFs of the group hold, in plain words
    keywords: str  # other words a person would use for it, space-separated


@dataclass(frozen=True)
class CatalogInfo:
    code: str
    chosen_on: date
    selection_note: str  # the selection bias, to state with any result over the catalogue


_INFO = {
    CATALOG_CODE: CatalogInfo(
        CATALOG_CODE,
        date(2026, 12, 20),
        "Not every ETF: 120 US-listed ETFs chosen after the fact, on 2026-12-20, among those that "
        "exist and grew large (no leveraged, inverse or volatility product). A backtest over this "
        "list carries that selection bias: say so with its results.",
    )
}


def catalog_info(code: str = CATALOG_CODE) -> CatalogInfo:
    """When catalogue ``code`` was chosen, and the selection bias to state with it."""
    if code not in _INFO:
        raise ValueError(f"unknown catalogue {code!r}")
    return _INFO[code]


def _entry(row: dict[str, str], line: int) -> CatalogEntry:
    try:
        return CatalogEntry(
            ticker=row["ticker"].strip(),
            composite_figi=row["composite_figi"].strip(),
            exposure_group=row["exposure_group"].strip(),
            asset_class=row["asset_class"].strip(),
            region=row["region"].strip(),
            legal_form=row["legal_form"].strip(),
            issuer_name=row["issuer_name"].strip(),
            benchmark_name=row["benchmark_name"].strip() or None,
            futures_based=_BOOL[row["futures_based"].strip().casefold()],
            added=date.fromisoformat(row["added"].strip()),
            removed=date.fromisoformat(row["removed"].strip()) if row["removed"].strip() else None,
        )
    except (KeyError, ValueError) as exc:
        raise ValueError(f"catalogue line {line}: {exc!r}") from None


def _read_csv(name: str, columns: tuple[str, ...]) -> list[dict[str, str]]:
    path = resources.files("market_data").joinpath(*_DATA_DIR, f"{name}.csv")
    reader = csv.DictReader(io.StringIO(path.read_text(encoding="utf-8")))
    if tuple(reader.fieldnames or ()) != columns:
        raise ValueError(f"catalogue {name}: columns must be {columns}")
    return list(reader)


def load_catalog(code: str = CATALOG_CODE) -> list[CatalogEntry]:
    """The entries of catalogue ``code``, validated (``ValueError`` names the bad row, or an
    unknown ``code``)."""
    catalog_info(code)  # refused here, before the code is part of a path
    rows = _read_csv(code, _COLUMNS)
    entries = [_entry(row, i) for i, row in enumerate(rows, start=2)]
    validate_catalog(entries)
    return entries


def validate_catalog(entries: Sequence[CatalogEntry]) -> None:
    """Unique tickers and composite FIGIs, closed vocabularies; ``ValueError`` names the row."""
    seen: dict[str, str] = {}
    for e in entries:
        for key, value in (("ticker", e.ticker), ("composite_figi", e.composite_figi)):
            if not value:
                raise ValueError(f"{e.ticker or '?'}: empty {key}")
            if (key, value) in seen:
                raise ValueError(f"{e.ticker}: duplicate {key} {value}")
            seen[(key, value)] = e.ticker
        if e.asset_class not in ASSET_CLASSES:
            raise ValueError(f"{e.ticker}: asset_class {e.asset_class!r} not in {ASSET_CLASSES}")
        if e.legal_form not in LEGAL_FORMS:
            raise ValueError(f"{e.ticker}: legal_form {e.legal_form!r} not in {LEGAL_FORMS}")


def load_exposure_groups(code: str = CATALOG_CODE) -> dict[str, ExposureGroup]:
    """Group code -> its plain words, one for each group of catalogue ``code`` and no other
    (``ValueError`` names the groups that do not match)."""
    catalog_info(code)
    groups = {
        r["exposure_group"]: ExposureGroup(r["exposure_group"], r["label"], r["keywords"])
        for r in _read_csv(EXPOSURE_FILE, _EXPOSURE_COLUMNS)
    }
    wrong = {e.exposure_group for e in load_catalog(code)} ^ set(groups)
    if wrong:
        raise ValueError(f"exposure groups without a label, or labels without one: {sorted(wrong)}")
    return groups


# --- search ------------------------------------------------------------------------------------

_CLASS_WORDS = {
    "equity": "equity stock share",
    "fixed_income": "bond fixed income debt",
    "commodity": "commodity",
    "currency": "currency",
    "real_estate": "real estate",
    "multi_asset": "multi asset",
}
# words that say nothing about what an ETF holds, dropped from a query
_FILLER = frozenset(
    "a an and any are available do etf exposure for fund give have i in is listed market me of on "
    "or show some that the there to track tracking want what which with you".split()
)
_ALIASES = (  # in this order, on lower-case text
    (re.compile(r"\bu\.\s?s\b\.?(\s?a\b\.?)?|\busa\b|\bunited states( of america)?\b"), "us"),
    (re.compile(r"(?<!latin )\bamerican?\b"), "us"),
    (re.compile(r"\b(?:non|ex)[\s-]us\b"), "ex us,"),  # "ex-US bonds": only the US is left out
    (re.compile(r"&|(?<=\bj)\.(?=p\.)"), ""),  # S&P -> sp, J.P. -> jp
    (re.compile(r"\bsp(?=\d)"), "sp "),  # S&P500
    (re.compile(r"\b(\d\d)/(\d\d)\b"), r"mix\1\2"),  # 60/40 is not 40/60
    # index names whose words would mislead: a bank, a leveraged product, a total market
    (re.compile(r"\bdeutsche bank\b"), "deutsche"),
    (re.compile(r"\bleveraged loans?\b"), "leveragedloan"),
    (re.compile(r"\btotal return\b"), ""),
)
# what follows is what the ETF leaves out, up to the next comma or bracket
_LEFT_OUT = re.compile(r"\b(?:ex|outside|without|excluding)\b([^,()]*)")


def _singular(word: str) -> str:
    if len(word) > 4 and word.endswith("ies"):
        return word[:-3] + "y"
    if len(word) > 3 and word.endswith("s") and not word.endswith("ss"):
        return word[:-1]
    return word


def _words(text: str) -> tuple[set[str], set[str]]:
    """(the words ``text`` says, the words it says are left out), in lower case and singular."""
    text = text.lower()
    for pattern, plain in _ALIASES:
        text = pattern.sub(plain, text)
    out = " ".join(_LEFT_OUT.findall(text))
    said = _LEFT_OUT.sub(" ", text)
    kept, left = ({_singular(w) for w in re.findall(r"[a-z0-9]+", part)} for part in (said, out))
    return kept - _FILLER, left - _FILLER


def search_catalog(
    query: str | None = None, *, asset_class: str | None = None, code: str = CATALOG_CODE
) -> list[CatalogEntry]:
    """The ETFs of catalogue ``code`` that ``query`` describes ("long US Treasuries", "iShares
    gold"), of ``asset_class`` when given; every one without either.

    Every word of the query must be a whole word of the ETF's label, keywords, ticker, issuer,
    index or class (case, plural and punctuation ignored, filler words dropped); one the ETF
    leaves out ("ex US", "outside the US") does not count, and in a query asks for the ETFs that
    leave it out. Those matched by label, class or ticker alone come first, then the catalogue's
    order. ETFs removed from the catalogue on or before today (UTC) are left out. No match: an
    empty list, never the nearest one. ``ValueError``: an unknown class or catalogue, a query
    without a word to search."""
    if asset_class is not None and asset_class not in ASSET_CLASSES:
        raise ValueError(f"asset_class {asset_class!r} not in {ASSET_CLASSES}")
    today = datetime.now(UTC).date()
    entries = [
        e
        for e in load_catalog(code)
        if (e.removed is None or e.removed > today) and asset_class in (None, e.asset_class)
    ]
    if query is None:
        return entries
    wanted, unwanted = _words(query)
    if not wanted and not unwanted:
        raise ValueError("the query has no word to search: say what the ETF should hold")
    groups = load_exposure_groups(code)
    first, then = [], []
    for e in entries:
        group = groups[e.exposure_group]
        label, left_out = _words(f"{group.label}, {_CLASS_WORDS[e.asset_class]}, {e.ticker}")
        more, more_out = _words(f"{group.keywords}, {e.issuer_name}, {e.benchmark_name or ''}")
        if unwanted <= left_out | more_out:
            if wanted <= label:
                first.append(e)
            elif wanted <= label | more:
                then.append(e)
    return first + then
