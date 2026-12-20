"""The public ETF benchmark catalogue (package data ``data/etf_catalog/<code>.csv``).

``mof_etf_v1``: 120 US-listed ETFs chosen on 2026-12-20 as benchmarks (US-listed, major issuer,
inception before 2017 except XLC, no leveraged, inverse or volatility product, no ETN; per exposure
the leader plus one or two equivalents). An ETF leaves the catalogue by a ``removed`` date on its
row, never by deleting the row (the published membership must end). The file holds public facts
only: tickers, composite FIGIs (OpenFIGI) and classes. ``benchmark_name`` is the index the ETF
tracks **today** (blank when not verified); past index changes are not recorded. The catalogue is an
ex-post choice: its universe starts each ETF at its first price (open-data-store
``catalog_intervals``).
"""

from __future__ import annotations

import csv
import io
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from importlib import resources

from open_data_store.contracts.standard.market import ASSET_CLASSES, LEGAL_FORMS

__all__ = ["CATALOG_CODE", "CatalogEntry", "load_catalog", "validate_catalog"]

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


def load_catalog(code: str = CATALOG_CODE) -> list[CatalogEntry]:
    """The entries of catalogue ``code``, validated (``ValueError`` names the bad row)."""
    path = resources.files("market_data").joinpath(*_DATA_DIR, f"{code}.csv")
    text = path.read_text(encoding="utf-8")
    reader = csv.DictReader(io.StringIO(text))
    if tuple(reader.fieldnames or ()) != _COLUMNS:
        raise ValueError(f"catalogue {code}: columns must be {_COLUMNS}")
    entries = [_entry(row, i) for i, row in enumerate(reader, start=2)]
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
