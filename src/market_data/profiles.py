"""Instrument profiles and catalogue members from the ETF catalogue (chantier 6, spec §6.2).

``build_profiles`` is pure: no I/O, no clock. Each catalogue entry resolves to one instrument
through its composite FIGI (the published identifiers, read latest), then is confirmed against
public sources:

- ``open_end_fund``: the latest N-CEN row of its series (series/class file, ticker → series) has
  ``IS_ETF`` = Y, is not a multi-inverse index fund and does not rely on rule 18f-4(c)(2)
  (leveraged/inverse);
- ``uit``: its EDGAR filer (``company_tickers.json``) filed an N-CEN with a UIT section;
- ``grantor_trust`` / ``commodity_pool``: its EDGAR filer files 10-K and no N-CEN;
- every entry: OpenFIGI ``securityType`` is ``ETP``.

An entry that fails any check is a conflict and yields no row at all (never a guess). Profiles and
members carry ``source_code`` ``mof_catalog`` (the reviewed catalogue file), SEC identifiers
``sec``; every row is stamped ``known_at`` = ``load_time``, ``collected``, basis ``load_time``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime

import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.contracts.standard.market import (
    CATALOG_MEMBERS,
    INSTRUMENT_IDENTIFIERS,
    INSTRUMENT_PROFILES,
)
from open_data_store.market.asof import latest

from market_data.etf_catalog import CATALOG_CODE, CatalogEntry

__all__ = ["CATALOG_SOURCE", "CONFLICT_SCHEMA", "ProfileBuild", "build_profiles"]

CATALOG_SOURCE = "mof_catalog"
SEC_SOURCE = "sec"
ETP = "ETP"
CONFLICT_SCHEMA = pa.schema([("ticker", pa.string()), ("reason", pa.string()),
                             ("detail", pa.string())])  # fmt: skip


@dataclass(frozen=True)
class ProfileBuild:
    profiles: pa.Table  # INSTRUMENT_PROFILES rows
    members: pa.Table  # CATALOG_MEMBERS rows
    identifiers: pa.Table  # INSTRUMENT_IDENTIFIERS rows (sec_series_id, sec_class_id, lei)
    conflicts: pa.Table  # CONFLICT_SCHEMA rows


class _Conflict(Exception):
    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(reason)
        self.reason, self.detail = reason, detail


def _figi_index(identifiers: pa.Table) -> dict[str, set[str]]:
    rows = latest(identifiers, INSTRUMENT_IDENTIFIERS.natural_key)
    rows = rows.filter(pc.equal(rows["id_scheme"], "composite_figi"))
    out: dict[str, set[str]] = {}
    for r in rows.select(["instrument_id", "id_value", "valid_to"]).to_pylist():
        if r["valid_to"] is None:
            out.setdefault(r["id_value"], set()).add(r["instrument_id"])
    return out


def _confirm(
    e: CatalogEntry,
    ncen: Mapping[str, dict],
    series: Mapping[str, dict],
    company_ciks: Mapping[str, str],
    forms_by_cik: Mapping[str, set[str]],
    figi_types: Mapping[str, str],
    uit_ciks: set[str],
) -> tuple[list[str], dict | None, dict | None]:
    """(evidence, N-CEN row, series row) or raises _Conflict."""
    if figi_types.get(e.composite_figi) != ETP:
        raise _Conflict("figi_not_etp", str(figi_types.get(e.composite_figi)))
    if e.legal_form == "open_end_fund":
        found = series.get(e.ticker, [])
        ids = sorted({r["series_id"] for r in found})
        if len(ids) > 1:
            raise _Conflict("series_ambiguous", ",".join(ids))
        s = found[0] if found else None
        n = ncen.get(s["series_id"]) if s else None
        if n is None:
            raise _Conflict("ncen_missing")
        flags = ("is_etf", "is_multi_inverse_index", "relies_18f4_leverage")
        if any(n[f] is None for f in flags):
            raise _Conflict("ncen_flag_missing", n["accession"])
        if n["is_etf"] is not True:
            raise _Conflict("ncen_not_etf", n["accession"])
        if n["is_multi_inverse_index"] is not False:
            raise _Conflict("ncen_inverse", n["accession"])
        if n["relies_18f4_leverage"] is not False:
            raise _Conflict("ncen_leveraged", n["accession"])
        return [f"n_cen:{n['accession']}"], n, s
    cik = company_ciks.get(e.ticker)
    if cik is None:
        raise _Conflict("cik_missing")
    forms = forms_by_cik.get(cik, set())
    if e.legal_form == "uit":
        if cik not in uit_ciks:
            raise _Conflict("not_a_uit", "no N-CEN UIT section for its filer")
        return ["n_cen:uit"], None, None
    if e.legal_form in ("grantor_trust", "commodity_pool"):
        if "10-K" not in forms or "N-CEN" in forms:
            raise _Conflict("edgar_form_mismatch", f"{e.legal_form} forms {sorted(forms)}")
        return ["edgar:10-K"], None, None
    raise _Conflict("legal_form_unchecked", e.legal_form)


def build_profiles(
    entries: Sequence[CatalogEntry],
    *,
    identifiers: pa.Table,
    ncen: pa.Table,
    series_classes: pa.Table,
    company_ciks: Mapping[str, str],
    forms_by_cik: Mapping[str, set[str]],
    figi_types: Mapping[str, str],
    first_sessions: Mapping[str, date],
    load_time: datetime,
    uit_ciks: set[str] | frozenset[str] = frozenset(),
    catalog_code: str = CATALOG_CODE,
) -> ProfileBuild:
    """Rows for every entry that passes its checks; the others in ``conflicts`` (one row each)."""
    if load_time.tzinfo is None or load_time.utcoffset() is None:
        raise ValueError("load_time must be timezone-aware")
    by_figi = _figi_index(identifiers)
    ncen_rows = {r["series_id"]: r for r in ncen.to_pylist()}
    series_rows: dict[str, list[dict]] = {}
    for r in series_classes.to_pylist():
        series_rows.setdefault(r["ticker"], []).append(r)
    stamp = dict(known_at_basis="load_time", known_at=load_time, known_at_kind="collected",
                 source_doc_id=None)  # fmt: skip
    profiles, members, ids, conflicts = [], [], [], []
    for e in entries:
        found = by_figi.get(e.composite_figi, set())
        try:
            if not found:
                raise _Conflict("unmapped_ticker", e.composite_figi)
            if len(found) > 1:
                raise _Conflict("ambiguous_ticker", ",".join(sorted(found)))
            evidence, n, s = _confirm(
                e, ncen_rows, series_rows, company_ciks, forms_by_cik, figi_types, set(uit_ciks)
            )
        except _Conflict as c:
            conflicts.append({"ticker": e.ticker, "reason": c.reason, "detail": c.detail or None})
            continue
        (inst,) = found
        inception = first_sessions.get(inst)
        profiles.append(
            dict(
                instrument_id=inst,
                instrument_type="etf",
                legal_form=e.legal_form,
                asset_class=e.asset_class,
                exposure_group=e.exposure_group,
                region=e.region,
                issuer_name=e.issuer_name,
                issuer_lei=n["lei"] if n else None,
                benchmark_name=e.benchmark_name,
                is_index_fund=n["is_index"] if n else None,
                leverage_factor=1.0,
                futures_based=e.futures_based,
                inception_date=inception,
                inception_basis="derived_first_price" if inception else None,
                status="active",
                closed_date=None,
                evidence=";".join([*evidence, f"openfigi:{ETP}"]),
                # stable across runs: a later run corrects by known_at, never a new key
                valid_date=e.added,
                source_code=CATALOG_SOURCE,
                **stamp,
            )
        )
        members.append(
            dict(
                catalog_code=catalog_code,
                instrument_id=inst,
                valid_to=e.removed,
                valid_date=e.added,
                source_code=CATALOG_SOURCE,
                **stamp,
            )  # fmt: skip
        )
        sec_ids = []
        if s:
            sec_ids += [("sec_series_id", s["series_id"]), ("sec_class_id", s["class_id"])]
        if n and n["lei"]:
            sec_ids.append(("lei", n["lei"]))
        for scheme, value in sec_ids:
            ids.append(
                dict(
                    instrument_id=inst,
                    id_scheme=scheme,
                    id_value=value,
                    valid_to=None,
                    link_reason=None,
                    valid_date=e.added,
                    source_code=SEC_SOURCE,
                    **stamp,
                )  # fmt: skip
            )
    return ProfileBuild(
        profiles=pa.Table.from_pylist(profiles, schema=INSTRUMENT_PROFILES.schema),
        members=pa.Table.from_pylist(members, schema=CATALOG_MEMBERS.schema),
        identifiers=pa.Table.from_pylist(ids, schema=INSTRUMENT_IDENTIFIERS.schema),
        conflicts=pa.Table.from_pylist(conflicts, schema=CONFLICT_SCHEMA),
    )
