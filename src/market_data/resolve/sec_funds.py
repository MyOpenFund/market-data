"""SEC fund readers for instrument profiles (chantier 6): N-CEN, series/class, tickers, submissions.

Public SEC EDGAR data under the SEC's fair-access policy: a declared User-Agent with a contact
(``MOF_SEC_USER_AGENT``, required, never defaulted) and at most ``SEC_MAX_RPS`` requests a second.
Every response is archived as received (``SecArchive``) before anything parses it, so a parsing bug
never loses what the SEC served.

- N-CEN data sets (quarterly ZIP of tab-separated files, ``FUND_REPORTED_INFO`` and
  ``SUBMISSION``): ETF, index and multi-inverse flags, rule 18f-4(c)(2) leveraged/inverse flag,
  series id and fund LEI. 1940 Act funds and UITs only: grantor trusts and commodity pools do not
  file N-CEN.
- Investment company series and class file (yearly CSV): ticker → CIK, series, class.
- ``company_tickers.json``: ticker → CIK for every EDGAR filer with a ticker (trusts, pools, UITs).
- ``submissions/CIK##########.json``: the forms a filer files (10-K for a trust or pool).

The data-set URL templates (``NCEN_URL``, ``SERIES_CLASS_URL``) are constructor parameters: the
SEC moves its data-set pages from time to time.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import time
import zipfile
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa

__all__ = [
    "NCEN_SCHEMA",
    "SEC_MAX_RPS",
    "SERIES_CLASS_SCHEMA",
    "SecArchive",
    "SecClient",
    "form_types",
    "parse_company_tickers",
    "merge_ncen",
    "parse_ncen",
    "parse_ncen_uit_ciks",
    "parse_series_classes",
    "user_agent_from_env",
]

SEC_MAX_RPS = 10
USER_AGENT_ENV = "MOF_SEC_USER_AGENT"
NCEN_URL = "https://www.sec.gov/files/dera/data/form-n-cen-data-sets/{quarter}_ncen.zip"
SERIES_CLASS_URL = (
    "https://www.sec.gov/files/investment/data/other/investment-company-series-class-information/"
    "investment-company-series-class-{year}.csv"
)
COMPANY_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik}.json"
TIMEOUT_S = 60.0

NCEN_SCHEMA = pa.schema(
    [
        ("series_id", pa.string()),
        ("fund_name", pa.string()),
        ("lei", pa.string()),
        ("is_etf", pa.bool_()),
        ("is_index", pa.bool_()),
        ("is_multi_inverse_index", pa.bool_()),
        ("relies_18f4_leverage", pa.bool_()),
        ("accession", pa.string()),
        ("filing_date", pa.date32()),
        ("report_period", pa.date32()),
    ]
)
SERIES_CLASS_SCHEMA = pa.schema(
    [("cik", pa.string()), ("series_id", pa.string()), ("class_id", pa.string()),
     ("ticker", pa.string())]
)  # fmt: skip


def user_agent_from_env(env: Mapping[str, str] | None = None) -> str:
    """The SEC User-Agent from ``MOF_SEC_USER_AGENT`` (a name and a contact address)."""
    value = ((os.environ if env is None else env).get(USER_AGENT_ENV) or "").strip()
    if not value:
        raise ValueError(
            f"{USER_AGENT_ENV} is not set: the SEC requires a declared User-Agent with a contact "
            "address (fair-access policy)"
        )
    return value


class SecArchive:
    """Raw SEC responses as received: ``<root>/sec/<kind>/<UTC time>-<sha256 prefix>.bin`` plus a
    ``.json`` sidecar (url, fetched_at, sha256, status). Files are never rewritten."""

    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)

    def put(self, kind: str, url: str, status: int, body: bytes, fetched_at: datetime) -> Path:
        digest = hashlib.sha256(body).hexdigest()
        directory = self.root / "sec" / kind
        directory.mkdir(parents=True, exist_ok=True)
        stem = f"{fetched_at.astimezone(UTC):%Y%m%dT%H%M%S%fZ}-{digest[:16]}"
        path = directory / f"{stem}.bin"
        if not path.exists():
            path.write_bytes(body)
            meta = {"url": url, "status": status, "sha256": digest,
                    "fetched_at": fetched_at.astimezone(UTC).isoformat()}  # fmt: skip
            (directory / f"{stem}.json").write_text(json.dumps(meta, sort_keys=True))
        return path


class SecClient:
    """Throttled, archiving SEC client (``SEC_MAX_RPS`` requests a second at most)."""

    def __init__(
        self,
        user_agent: str,
        *,
        archive: SecArchive,
        max_rps: float = SEC_MAX_RPS,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        ncen_url: str = NCEN_URL,
        series_class_url: str = SERIES_CLASS_URL,
    ) -> None:
        if not user_agent.strip():
            raise ValueError("user_agent is empty")
        if not 0 < max_rps <= SEC_MAX_RPS:
            raise ValueError(f"max_rps must be in (0, {SEC_MAX_RPS}]")
        self.archive = archive
        self._interval = 1.0 / max_rps
        self._clock, self._sleep, self._now = clock, sleep, now
        self._next: float | None = None
        self.ncen_url, self.series_class_url = ncen_url, series_class_url
        self._http = httpx.Client(
            transport=transport, timeout=TIMEOUT_S, headers={"User-Agent": user_agent.strip()}
        )

    def close(self) -> None:
        self._http.close()

    def _get(self, kind: str, url: str) -> bytes:
        if self._next is not None:
            wait = self._next - self._clock()
            if wait > 0:
                self._sleep(wait)
        self._next = self._clock() + self._interval
        response = self._http.get(url)
        self.archive.put(kind, url, response.status_code, response.content, self._now())
        if response.status_code != 200:
            raise RuntimeError(f"SEC {kind} request answered HTTP {response.status_code}")
        return response.content

    def fetch_ncen(self, quarter: str) -> bytes:
        """The N-CEN data set of ``quarter`` (e.g. ``"2026q2"``), as a ZIP."""
        return self._get("ncen", self.ncen_url.format(quarter=quarter))

    def fetch_series_classes(self, year: int) -> bytes:
        return self._get("series_classes", self.series_class_url.format(year=year))

    def fetch_company_tickers(self) -> bytes:
        return self._get("company_tickers", COMPANY_TICKERS_URL)

    def fetch_submissions(self, cik: str) -> dict[str, Any]:
        body = self._get("submissions", SUBMISSIONS_URL.format(cik=cik.zfill(10)))
        return json.loads(body)


def _yes(value: str | None) -> bool | None:
    v = (value or "").strip().upper()
    return {"Y": True, "N": False}.get(v)


def _date(value: str) -> date | None:
    v = value.strip()
    for fmt in ("%Y-%m-%d", "%d-%b-%Y", "%m/%d/%Y"):
        try:
            return datetime.strptime(v, fmt).date()
        except ValueError:
            continue
    return None


def _tsv(z: zipfile.ZipFile, table: str) -> list[dict[str, str]]:
    names = [n for n in z.namelist() if Path(n).stem.upper() == table]
    if not names:
        raise ValueError(f"N-CEN data set has no {table} file")
    text = z.read(names[0]).decode("utf-8-sig")
    # plain tab-separated, no quoting (a field may start with a quote character)
    return list(csv.DictReader(io.StringIO(text), delimiter="\t", quoting=csv.QUOTE_NONE))


_FUND_FLAGS = ("IS_ETF", "IS_INDEX", "IS_MULTI_INVERSE_INDEX", "IS_RELYON_RULE_18F_4C2")


def _zip(data: bytes) -> zipfile.ZipFile:
    try:
        return zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        raise ValueError("N-CEN data set is not a ZIP file") from None


def _submissions(z: zipfile.ZipFile) -> dict[str, dict[str, Any]]:
    out = {}
    for r in _tsv(z, "SUBMISSION"):
        acc = (r.get("ACCESSION_NUMBER") or "").strip()
        out[acc] = {
            "cik": (r.get("CIK") or "").strip(),
            "filing_date": _date(r.get("FILING_DATE") or ""),
            "period": _date(r.get("REPORT_ENDING_PERIOD") or ""),
        }
    return out


def parse_ncen(data: bytes) -> pa.Table:
    """One row per series id (``NCEN_SCHEMA``), from its latest report period, then latest
    filing, then accession. Flags are ``Y``/``N`` → bool, anything else → null; a missing flag
    column raises ``ValueError``."""
    with _zip(data) as z:
        funds = _tsv(z, "FUND_REPORTED_INFO")
        subs = _submissions(z)
    if funds:
        missing = [c for c in ("ACCESSION_NUMBER", "SERIES_ID", "LEI", *_FUND_FLAGS)
                   if c not in funds[0]]  # fmt: skip
        if missing:
            raise ValueError(f"N-CEN FUND_REPORTED_INFO lacks column(s) {missing}")
    best: dict[str, dict[str, Any]] = {}
    ranks: dict[str, tuple] = {}
    for r in funds:
        series = (r.get("SERIES_ID") or "").strip()
        if not series:
            continue
        acc = r["ACCESSION_NUMBER"].strip()
        sub = subs.get(acc, {})
        row = {
            "series_id": series,
            "fund_name": (r.get("FUND_NAME") or "").strip() or None,
            "lei": (r.get("LEI") or "").strip() or None,
            "is_etf": _yes(r.get("IS_ETF")),
            "is_index": _yes(r.get("IS_INDEX")),
            "is_multi_inverse_index": _yes(r.get("IS_MULTI_INVERSE_INDEX")),
            "relies_18f4_leverage": _yes(r.get("IS_RELYON_RULE_18F_4C2")),
            "accession": acc,
            "filing_date": sub.get("filing_date"),
            "report_period": sub.get("period"),
        }
        # the latest report period, then the latest filing (an amendment of an older period
        # never beats a newer period's report), then the accession
        rank = (sub.get("period") or date.min, row["filing_date"] or date.min, acc)
        if series not in best or rank > ranks[series]:
            best[series], ranks[series] = row, rank
    return pa.Table.from_pylist(sorted(best.values(), key=lambda x: x["series_id"]), NCEN_SCHEMA)


def merge_ncen(tables: Sequence[pa.Table]) -> pa.Table:
    """Several quarterly ``parse_ncen`` tables → one row per series, the latest report period,
    then the latest filing, then the accession (the same rank as within one data set)."""
    best: dict[str, dict[str, Any]] = {}
    for table in tables:
        for r in table.to_pylist():
            rank = (r["report_period"] or date.min, r["filing_date"] or date.min, r["accession"])
            cur = best.get(r["series_id"])
            if cur is None or rank > (
                cur["report_period"] or date.min,
                cur["filing_date"] or date.min,
                cur["accession"],
            ):
                best[r["series_id"]] = r
    return pa.Table.from_pylist(sorted(best.values(), key=lambda x: x["series_id"]), NCEN_SCHEMA)


def parse_ncen_uit_ciks(data: bytes) -> set[str]:
    """CIKs (10 digits) of the filers whose N-CEN in this data set has a UIT section: positive
    evidence that a registrant is a unit investment trust."""
    with _zip(data) as z:
        subs = _submissions(z)
        try:
            uits = _tsv(z, "UIT")
        except ValueError:
            return set()
    accs = {(r.get("ACCESSION_NUMBER") or "").strip() for r in uits}
    return {subs[a]["cik"].zfill(10) for a in accs if a in subs and subs[a]["cik"]}


def _norm(header: str) -> str:
    return "".join(ch for ch in header.casefold() if ch.isalnum())


def parse_series_classes(data: bytes) -> pa.Table:
    """Rows with a ticker only (``SERIES_CLASS_SCHEMA``); CIK zero-padded to 10 digits."""
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = data.decode("cp1252")  # SEC CSVs are mostly UTF-8, some carry Windows-1252
    reader = csv.DictReader(io.StringIO(text))
    cols = {_norm(h): h for h in reader.fieldnames or ()}
    need = {"cik": ("ciknumber", "cik"), "series_id": ("seriesid",), "class_id": ("classid",),
            "ticker": ("classticker", "ticker")}  # fmt: skip
    found = {}
    for key, options in need.items():
        name = next((cols[o] for o in options if o in cols), None)
        if name is None:
            raise ValueError(f"series/class file has no {key} column")
        found[key] = name
    rows = []
    for r in reader:
        ticker = (r[found["ticker"]] or "").strip().upper()
        if not ticker:
            continue
        rows.append(
            {
                "cik": (r[found["cik"]] or "").strip().zfill(10),
                "series_id": (r[found["series_id"]] or "").strip(),
                "class_id": (r[found["class_id"]] or "").strip(),
                "ticker": ticker,
            }
        )
    return pa.Table.from_pylist(rows, SERIES_CLASS_SCHEMA)


def parse_company_tickers(data: bytes) -> dict[str, str]:
    """Ticker → CIK (10 digits) from ``company_tickers.json``."""
    body = json.loads(data)
    return {
        str(v["ticker"]).upper(): str(v["cik_str"]).zfill(10)
        for v in body.values()
        if isinstance(v, dict) and v.get("ticker")
    }


def form_types(submissions: Mapping[str, Any]) -> set[str]:
    """The form types of a filer's recent filings (``filings.recent.form``)."""
    recent = (submissions.get("filings") or {}).get("recent") or {}
    return {str(f) for f in recent.get("form") or ()}
