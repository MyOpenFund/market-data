"""Operator pipeline: the plain functions behind the ``market-data`` CLI (one per command).

Steps and what ``--write`` (``write=True``) writes; without it a step computes everything it can
and writes nothing (a dry run):

``load_history``
    The history-file adapter (``FileHistory.build_all``): landing batches for ``prices``,
    ``corporate_actions``, ``vendor_total_return``, ``index_snapshots`` and ``fetch_log``
    (producer ``PRODUCER``, rows of the code the export's manifest declares), and, in the step's
    private run directory, ``observations.parquet`` (the only place the export's labels live),
    ``spans.parquet`` (per member, from the fetch log and every filed snapshot, a restated
    load included) and ``sources.parquet`` (the manifest's declaration) for ``map``. Those
    are written first: batches that landed without them could never be mapped.
``declare``
    Only a ``sources`` batch: declarations given by the caller (a manifest's, installed
    adapters'), for a store whose rows are already published (no reload).
``plan_fetch`` / ``fetch``
    The requests a fetch would make and the quota they would spend (dry run); with ``write``,
    every FetchResult the adapter yields is put in the raw archive as it arrives (an ``error``
    result included, before the adapter raises).
``map_identifiers``
    ``build_mapping`` over identifier observations (the history load's, the archived ``symbols``
    fetches) and series spans, the published identifiers (``existing``), the manual mapping and,
    when asked, OpenFIGI answers: an ``instrument_identifiers`` batch and the private mapping
    report (unresolved, ambiguous, changed series and labels left out, as Parquet in the run
    directory: they hold source symbols, never published).
``build``
    ``build_prices`` / ``build_actions`` / ``build_fetch_log`` over the archive of one source,
    limited to the symbols given (the CLI passes the source's mapped universe): landing
    batches for ``prices``, ``corporate_actions`` and ``fetch_log``. The published fetch log
    holds **prices fetches only**: the contract has no kind column, and an actions or symbols
    fetch would read as price coverage; every kind is still counted in the run summary. An
    adapter with a vendor-adjusted series (Tiingo) gets ``check_prices``' vendor-divergence
    check from its archived payloads (``vendor_adjusted``).
``index_reference``
    For the indices of a history export's snapshots that have a calendar rule
    (``index_calendar.RULES``): an ``index_calendar`` batch (``CALENDAR_SOURCE``, events from
    the first snapshot year to the load year + ``horizon_years``, retirements of published
    events of those indices and that range that moved), and an ``index_changes`` batch
    (``CHANGES_SOURCE``): the public dated changes confirmed against the export's snapshot
    transitions, keyed on the export's tokens (``snapshot_source_code`` = the export's
    ``source_code``), with retirements of the published changes of that snapshot source and the
    export's indices that are no longer confirmed (so the public files must be the complete
    set; ``index_changes.changes_table``). A row identical to the latest
    published version of its key (every column but ``known_at``) is not written again: an
    identical rerun writes nothing. ``reason`` and ``reference`` are published null (free text
    that may name the company); the confirmed detail (member id, change, date, reason,
    reference, evidence) and the confirmation counts (per index and year) go to the run
    directory (``INDEX_CONFIRMED_FILE``, ``INDEX_COUNTS_FILE``); the step's line carries totals
    only. The calendar's first year is the first snapshot year of the ruled indices.
``compositions``
    The members of the S&P 500 and the Nasdaq-100 from their Wikipedia pages
    (``compositions.step``): ``index_snapshots``, ``index_changes`` and the ``wikipedia:<symbol>``
    rows of ``instrument_identifiers``, one batch each. What the store holds already is not
    written again. An index whose two pages disagree lands nothing and does not stop the other
    one. Statuses and counts are on the line; the names (what differs, what has no instrument)
    go to the run directory (``COMPOSITIONS_FILE``).
    ``compare_compositions``: every composition of the file sources against Wikipedia's of the same
    date, nothing landed.
``report``
    The newest piece of each step merged into one ``RunSummary`` with the store's coverage of
    one index (``store_coverage``) when the caller computed it, written as
    ``<run_id>-report.json`` / ``.md`` (``reports.write_report``). The report requires coverage:
    without it the reason ``coverage_not_run`` degrades it.

Declarations (Chantier 2 Spec §5.2): every landing of a step carries, in one ``sources`` batch
(``SOURCES``), the declaration of each ``source_code`` its batches hold whose declaration differs
from the published one (``published``: ``open_data_store.sources.published_sources``; none
given, or no store configured: every one lands, a same-content vintage at worst). A code with no
declaration at all raises ``UndeclaredSourceError`` before any batch is written: its rows would
not be published (left pending by the publisher, an error in its run report). The declarations a
step knows: the installed ones (``declarations``), the store's, and the step's own (a
manifest's). Producers fail closed on an undeclared code (``map_identifiers``,
``openfigi_series``, ``store_coverage``); readers (``api.prices``) stay permissive.

Run directory and pieces: a ``--write`` step keeps ``<reports>/runs/<run_id>/summary.json`` (its
``RunSummary`` as a dict, label-free) plus its private artifacts; ``reports`` is
``MOF_MARKET_REPORTS``, a private path outside any git checkout. ``report`` reads the newest
``summary.json`` per (step, source, kind) (the source of a history load is its manifest's
``source_code``, failed or not, so a later success supersedes a failure; a load whose manifest
could not be read has none, and any later history load supersedes it); a ``fetch`` piece is left
out for a source that has a ``build`` piece (the build re-reads every archived fetch of the
source: a superset).

Step outcome: ``error`` when the step raised; else ``degraded`` when the summary has a reason in
the step's scope (``STEP_SCOPES``: a fetch is judged on failed fetches and on having recorded a
fetch of its own kind, ``FETCHES_NOT_RECORDED``; a mapping not on the fetch logs); else
``ok``. ``report`` is judged on every reason (``reports.RunSummary``).

``summarize_safely`` wraps ``reports.summarize``: an exception (a caller bug, an unknown contract
name) yields an ``error`` summary naming its type only, so a run never ends without a report.
"""

from __future__ import annotations

import json
import math
import os
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from statistics import median_high
from typing import Any, Literal

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from open_data_store.config import ENV_DATA_ROOT
from open_data_store.contracts.base import Contract
from open_data_store.contracts.standard.market import (
    CATALOG_MEMBERS,
    CORPORATE_ACTIONS,
    FETCH_LOG,
    INDEX_CALENDAR,
    INDEX_CHANGES,
    INDEX_SNAPSHOTS,
    INSTRUMENT_IDENTIFIERS,
    INSTRUMENT_PROFILES,
    PRICES,
    VENDOR_TOTAL_RETURN,
)
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.market.asof import latest
from open_data_store.market.asof import sessions as _sessions
from open_data_store.market.coverage import (
    COVERAGE_PER_MEMBER_SCHEMA,
    COVERAGE_PER_SESSION_SCHEMA,
    DEFAULT_MAX_MISSING_SHARE,
    DEFAULT_MIN_DELISTING_GAP_SESSIONS,
    CoverageResult,
    coverage,
)
from open_data_store.market.membership import (
    DEFAULT_STALENESS_DAYS,
    membership_intervals,
    unresolved_members,
)
from open_data_store.market.returns import resolve_prices
from open_data_store.market.store import load_market_inputs
from open_data_store.sources import (
    SourceInfo,
    describe_sources,
    discover_sources,
    infos_from_table,
    sources_table,
)
from open_data_store.writer.batch import write_batch

from market_data.adapters.base import (
    FETCH_KINDS,
    VOLUME_ROUNDINGS,
    WHOLE_MARKET_SYMBOL,
    Adapter,
    FetchResult,
)
from market_data.archive import MemoryArchive, RawArchive
from market_data.build import (
    ROW_STATUSES,
    BuildResult,
    build_actions,
    build_fetch_log,
    build_prices,
)
from market_data.compositions import compare as _compare
from market_data.compositions import step as _compositions
from market_data.compositions.links import Links
from market_data.compositions.pages import SOURCE as WIKIPEDIA
from market_data.compositions.pages import IndexPages, PageArchive, WikipediaClient
from market_data.compositions.timeline import Correction
from market_data.etf_catalog import CATALOG_CODE, CatalogEntry
from market_data.index_calendar import DEFAULT_HORIZON_YEARS, RULES, calendar_table
from market_data.index_changes import (
    DEFAULT_NAME_THRESHOLD,
    changes_table,
    confirm_changes,
    read_public_changes,
)
from market_data.profiles import build_profiles
from market_data.quality import check_prices, fetch_coverage, unusable_cash
from market_data.reports import REASONS, RunSummary, kept_out_counts, summarize, write_report
from market_data.resolve import listings as _listings
from market_data.resolve import mapping as _mapping
from market_data.resolve.openfigi import figi_results, us_ticker_job
from market_data.resolve.sec_funds import (
    form_types,
    merge_ncen,
    parse_company_tickers,
    parse_ncen,
    parse_ncen_uit_ciks,
    parse_series_classes,
)

__all__ = [
    "CALENDAR_SOURCE",
    "CHANGES_SOURCE",
    "COMPOSITIONS_FILE",
    "DEFAULT_MIC",
    "INDEX_CONFIRMED_FILE",
    "INDEX_COUNTS_FILE",
    "PRODUCER",
    "STEPS",
    "STEP_SCOPES",
    "CompositionReport",
    "FetchPlan",
    "PlannedRequest",
    "StepResult",
    "UndeclaredSourceError",
    "archive_observations",
    "archive_spans",
    "build",
    "changed_declarations",
    "compare_compositions",
    "compositions",
    "corroborating_codes",
    "declarations",
    "declare",
    "fetch",
    "index_reference",
    "land",
    "landing_root",
    "load_history",
    "map_identifiers",
    "mapped_symbols",
    "new_run_id",
    "openfigi_series",
    "plan_fetch",
    "report",
    "save_piece",
    "shipped_adapter_classes",
    "store_coverage",
    "vendor_adjusted",
    "saved_artifacts",
    "saved_declarations",
    "summarize_safely",
]

PRODUCER = "market-data"
DEFAULT_MIC = "XNYS"
RUNS_DIR = "runs"
SUMMARY_FILE = "summary.json"
OBSERVATIONS_FILE = "observations.parquet"
SPANS_FILE = "spans.parquet"
DECLARATION_FILE = "sources.parquet"  # a history load's declaration, for ``map``
INDEX_COUNTS_FILE = "index_changes_counts.parquet"  # index-reference's private counts
# index-reference's private confirmed detail (member ids, reasons, references: never published)
INDEX_CONFIRMED_FILE = "index_changes_confirmed.parquet"
COMPOSITIONS_FILE = "compositions.json"  # compositions' private detail (names)
COMPARISON_FILE = "comparison.json"  # the comparison's private detail (names)
CALENDAR_SOURCE = "index_rules"  # the rule-derived review calendar's source code
CHANGES_SOURCE = "index_public"  # the confirmed public changes' source code
STEPS = ("load-history", "declare", "fetch", "map", "build", "index-reference", "report")
# A fetch step that archived nothing of its kind (a step-level reason, not a report one).
FETCHES_NOT_RECORDED = "fetches_not_recorded"
# The step-level reasons of ``compositions``.
COMPOSITION_CONFLICT = "composition_conflict"  # the two pages of an index disagree
WIKIPEDIA_UNAVAILABLE = "wikipedia_unavailable"  # a page was not read, or never was
WIKIPEDIA_UNUSABLE = "wikipedia_page_unusable"  # a page was read, and cannot be used
NOTHING_COMPARED = "nothing_compared"  # no composition of a file source to compare with
# The reasons a step is judged on (``report``: all of them).
STEP_SCOPES: Mapping[str, tuple[str, ...]] = {
    "load-history": ("fetch_logs_not_recorded", "failed_fetches", "unusable_cash_actions"),
    "declare": (),
    "fetch": ("failed_fetches",),  # plus FETCHES_NOT_RECORDED for its own kind
    "map": ("mapping_not_recorded", "unresolved_identifiers", "ambiguous_identifiers"),
    "build": ("fetch_logs_not_recorded", "failed_fetches", "unusable_cash_actions"),
    "index-reference": (),
    "compositions": (),  # its reasons are step-level
    "profiles": (),
    "report": REASONS,
}
_RUN_STAMP = "%Y%m%dT%H%M%S%fZ"
PROFILE_CONFLICTS_FILE = "conflicts.parquet"
_SUMMARY_SECTIONS = (
    "builder_drops",
    "kept_out",
    "file_load",
    "mapping",
    "quality",
    "fetches",
    "failed_fetches",
    "written",
    "unusable_cash",
)


# --- results and run bookkeeping ----------------------------------------------------------------


@dataclass(frozen=True)
class StepResult:
    """One step's summary and the counts its one-line summary shows (never a label)."""

    step: str
    summary: RunSummary
    write: bool
    source: str | None = None
    counts: Mapping[str, int] = field(default_factory=dict)
    run_dir: Path | None = None
    # a fetch's kind, "compare" for a comparison (pieces are keyed by step, source and kind)
    kind: str | None = None
    # step-level reasons outside the summary's vocabulary (a fetch that recorded nothing)
    extra_reasons: tuple[str, ...] = ()
    # settings that shape the rows (a build's ``volume_rounding``): on the line and the record, so
    # a rebuild under another setting can be told apart (it conflicts with published rows). For
    # ``compositions``: the status of each index, and those whose history is cut short
    parameters: Mapping[str, str] = field(default_factory=dict)
    # counts by index and year: on the record only, too many for the line (``compositions``)
    by_year: Mapping[str, Mapping[str, Mapping[str, int]]] = field(default_factory=dict)

    @property
    def reasons(self) -> tuple[str, ...]:
        scope = STEP_SCOPES[self.step]
        return (*(r for r in self.summary.reasons if r in scope), *self.extra_reasons)

    @property
    def outcome(self) -> str:
        if self.summary.error is not None:
            return "error"
        return "degraded" if self.reasons else "ok"

    def line(self) -> str:
        """The one-line summary: step, outcome, counts, reasons, run id."""
        parts = [f"{self.step}: {self.outcome}" + ("" if self.write else " (dry run)")]
        if self.source:
            parts.append(f"source={self.source}")
        parts += [f"{k}={v}" for k, v in self.counts.items()]
        parts += [f"{k}={v}" for k, v in self.parameters.items()]
        if self.summary.error:
            parts.append(f"error={self.summary.error}")
        if self.reasons:
            parts.append("reasons=" + ",".join(self.reasons))
        parts.append(f"run={self.summary.run_id}")
        return " ".join(parts)


def new_run_id(step: str, at: datetime) -> str:
    """``<UTC time>-<step>``: sorts by time, matches the report's run-id rule."""
    return f"{at.astimezone(UTC).strftime(_RUN_STAMP)}-{step}"


def landing_root(flag: Path | str | None = None, env: Mapping[str, str] | None = None) -> Path:
    """``--landing`` when given, else ``$OPEN_DATA_STORE_DATA_ROOT/landing`` (the store's
    ``StoreConfig.landing``); neither: ``ValueError``."""
    if flag:
        return Path(flag)
    root = (os.environ if env is None else env).get(ENV_DATA_ROOT, "").strip()
    if not root:
        raise ValueError(f"no landing root: pass --landing or set {ENV_DATA_ROOT}")
    return Path(root) / "landing"


def _run_dir(reports: Path | str, run_id: str) -> Path:
    path = Path(reports) / RUNS_DIR / run_id
    path.mkdir(parents=True, exist_ok=True)
    return path


def summarize_safely(run_id: str, *, started_at: datetime, **parts: Any) -> RunSummary:
    """``reports.summarize``; if it raises, an ``error`` summary naming the exception's type."""
    finished = parts.pop("finished_at", None) or datetime.now(UTC)
    try:
        return summarize(run_id, started_at=started_at, finished_at=finished, **parts)
    except Exception as exc:  # noqa: BLE001 - doctrine: a run never ends without a report
        return summarize(run_id, started_at=started_at, finished_at=finished, error=exc)


def save_piece(reports: Path | str, result: StepResult) -> Path:
    """Keep the step's summary in its run directory for ``report`` (label-free JSON)."""
    path = _run_dir(reports, result.summary.run_id) / SUMMARY_FILE
    data = {
        "step": result.step,
        "source": result.source,
        "kind": result.kind,
        "parameters": dict(result.parameters),
        "by_year": dict(result.by_year),
        "summary": result.summary.to_dict(),
    }
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return path


def saved_artifacts(reports: Path | str, step: str, name: str) -> list[Path]:
    """Artifact ``name`` of the newest successful run of ``step`` that kept one (empty when
    none). Successful: its run record (``summary.json``) exists and holds no error, so the
    artifacts of a run whose batches failed to land are never picked."""
    base = Path(reports) / RUNS_DIR
    if not base.is_dir():
        return []
    for run in sorted(base.glob(f"*-{step}"), reverse=True):
        record = run / SUMMARY_FILE
        if not (run / name).is_file() or not record.is_file():
            continue
        if json.loads(record.read_text(encoding="utf-8"))["summary"]["error"] is None:
            return [run / name]
    return []


# --- declarations -------------------------------------------------------------------------------


class UndeclaredSourceError(ValueError):
    """Rows of source codes nobody declares: refused before any batch is written (they would not
    be published: left pending by the publisher). ``codes``: the codes, sorted."""

    def __init__(self, codes: Iterable[str]) -> None:
        self.codes = tuple(sorted(set(codes)))
        super().__init__(
            f"no declaration for source code(s) {list(self.codes)}: declare them first "
            "(a history file's manifest, an installed adapter, or `market-data declare`)"
        )


def declarations(extra: Iterable[SourceInfo] = ()) -> dict[str, SourceInfo]:
    """Code -> declaration: the installed ones (``discover_sources``: adapters and the built-in
    ``manual``) plus ``extra`` (a manifest's). A code declared twice with different content is
    a ``ContractError``."""
    return discover_sources(list(extra))


def changed_declarations(
    infos: Iterable[SourceInfo], published: Mapping[str, SourceInfo]
) -> list[SourceInfo]:
    """The declarations of ``infos`` that differ from the published one of their code (every
    field compared; none published: it differs), sorted by code."""
    return sorted((i for i in infos if published.get(i.code) != i), key=lambda i: i.code)


def _write(
    contracts_tables: Iterable[tuple[Contract, pa.Table]],
    *,
    landing: Path,
    run_id: str,
    declared: Mapping[str, SourceInfo],
    published: Mapping[str, SourceInfo],
    known_at: datetime | None = None,
    max_batch_rows: int | None = None,
) -> dict[str, int]:
    """One landing batch per non-empty table (an empty batch is refused by the writer), after
    one ``sources`` batch holding the declaration (from ``declared``) of every ``source_code``
    of those tables that differs from ``published`` (stamped ``known_at``, default now). A code
    absent from ``declared``: ``UndeclaredSourceError``, before anything is written. Returns
    contract -> rows written (``sources`` only when its batch landed). ``max_batch_rows``: a
    table above it lands as consecutive slices of at most that many rows, in its row order, one
    batch each (the NAS publisher's memory is bounded by a batch)."""
    if max_batch_rows is not None and max_batch_rows < 1:
        raise ValueError("max_batch_rows must be >= 1")
    pairs = list(contracts_tables)
    codes: set[str] = set()
    for _, table in pairs:
        if table.num_rows and "source_code" in table.column_names:
            codes.update(c for c in pc.unique(table["source_code"]).to_pylist() if c is not None)
    missing = codes - set(declared)
    if missing:
        raise UndeclaredSourceError(missing)
    written: dict[str, int] = {}
    changed = changed_declarations((declared[c] for c in codes), published)
    if changed:
        table = sources_table(changed, known_at=known_at or datetime.now(UTC))
        ref = write_batch(SOURCES, table, landing_root=landing, run_id=run_id, producer=PRODUCER)
        written[SOURCES.name] = ref.rows
    for contract, table in pairs:
        written.setdefault(contract.name, 0)
        step = max_batch_rows or table.num_rows
        for offset in range(0, table.num_rows, step or 1):
            ref = write_batch(
                contract,
                table.slice(offset, step),
                landing_root=landing,
                run_id=run_id,
                producer=PRODUCER,
            )
            written[contract.name] += ref.rows
    return written


def land(
    contracts_tables: Iterable[tuple[Contract, pa.Table]],
    *,
    landing: Path,
    run_id: str,
    published: Mapping[str, SourceInfo],
    known_at: datetime | None = None,
    max_batch_rows: int | None = None,
) -> dict[str, int]:
    """Land rows a caller built itself (the daily job's fallback mapping rows) the way every step
    does: the declarations of their codes (the installed ones and ``published``) that differ
    from ``published`` first, then one batch per table (split above ``max_batch_rows``).
    Returns contract -> rows written."""
    return _write(
        contracts_tables,
        landing=landing,
        run_id=run_id,
        declared={**published, **declarations()},
        published=published,
        known_at=known_at,
        max_batch_rows=max_batch_rows,
    )


def declare(
    infos: Iterable[SourceInfo],
    *,
    run_id: str,
    started_at: datetime,
    write: bool,
    landing: Path | None = None,
    published: Mapping[str, SourceInfo] | None = None,
    known_at: datetime | None = None,
) -> StepResult:
    """Land only a ``sources`` batch: the declarations of ``infos`` that differ from
    ``published`` (none given: every one). ``counts["sources"]``: the declarations that land
    (dry run: would land). Two different declarations of one code: ``ValueError``, before
    anything is written (the same one twice counts once)."""
    if write and landing is None:
        raise ValueError("declare --write needs a landing root")
    by_code: dict[str, SourceInfo] = {}
    for info in infos:
        if by_code.setdefault(info.code, info) != info:
            raise ValueError(f"two different declarations of source code {info.code!r}")
    changed = changed_declarations(by_code.values(), published or {})
    written = None
    if write:
        assert landing is not None
        written = {SOURCES.name: 0}
        if changed:
            table = sources_table(changed, known_at=known_at or datetime.now(UTC))
            ref = write_batch(
                SOURCES, table, landing_root=landing, run_id=run_id, producer=PRODUCER
            )
            written[SOURCES.name] = ref.rows
    summary = summarize_safely(run_id, started_at=started_at, written=written)
    return StepResult("declare", summary, write, None, {"sources": len(changed)})


# --- load-history -------------------------------------------------------------------------------


def load_history(
    directory: Path | str,
    *,
    run_id: str,
    started_at: datetime,
    write: bool,
    landing: Path | None = None,
    reports: Path | str | None = None,
    previous_snapshots: pa.Table | None = None,
    load_time: datetime | None = None,
    published: Mapping[str, SourceInfo] | None = None,
    **file_options: Any,
) -> StepResult:
    """Load a history-file export (see the module docstring). ``published``: the store's
    declarations (none: the manifest's declaration lands whatever the store holds).
    ``file_options`` go to ``FileHistory`` (``salt``, ``exchange_mics``,
    ``max_non_session_share``...)."""
    from market_data.adapters.file import FileHistory

    if write and (landing is None or reports is None):
        raise ValueError("load-history --write needs a landing root and a reports directory")
    load = load_time or datetime.now(UTC)
    history = FileHistory(directory, **file_options)
    loaded = history.build_all(load, previous_snapshots=previous_snapshots)
    tables = (
        (PRICES, loaded.prices),
        (CORPORATE_ACTIONS, loaded.corporate_actions),
        (VENDOR_TOTAL_RETURN, loaded.vendor_total_return),
        (INDEX_SNAPSHOTS, loaded.index_snapshots),
        (FETCH_LOG, loaded.fetch_log),
    )
    written = None
    run = None
    if write:
        assert landing is not None and reports is not None
        # the run's private artifacts first: batches without them could never be mapped
        run = _run_dir(reports, run_id)
        pq.write_table(loaded.observations, run / OBSERVATIONS_FILE)
        # spans from every filed snapshot: a restated load's index_snapshots hold only the
        # rows that changed, and would shorten (or drop) the span of every unchanged member
        spans = _mapping.spans_from_fetch_log(loaded.fetch_log, snapshots=history.snapshots())
        pq.write_table(spans, run / SPANS_FILE)
        pq.write_table(sources_table([history.info], known_at=load), run / DECLARATION_FILE)
        written = _write(
            tables,
            landing=landing,
            run_id=run_id,
            declared=declarations([history.info]),
            published=published or {},
            known_at=load,
        )
    summary = summarize_safely(
        run_id,
        started_at=started_at,
        load_report=loaded.report,
        written=written,
        unusable_cash={history.source_code: loaded.report.unusable_cash},
    )
    counts = {c.name: t.num_rows for c, t in tables}
    counts["observations"] = loaded.observations.num_rows
    return StepResult("load-history", summary, write, history.source_code, counts, run)


# --- fetch --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class PlannedRequest:
    source_symbol: str
    kind: str
    requested_from: date | None
    requested_to: date | None


@dataclass(frozen=True)
class FetchPlan:
    """The requests a fetch would make (lists counted as one request each: pages come on top)
    and a sentence on the quota they would spend."""

    source: str
    requests: tuple[PlannedRequest, ...]
    quota: str


def _closed_sessions(mic: str, start: date, end: date, now: datetime) -> list[date]:
    cal = _sessions(mic, start, end)
    return [
        d
        for d, close in zip(
            cal["session_date"].to_pylist(), cal["close_utc"].to_pylist(), strict=True
        )
        if close <= now
    ]


def plan_fetch(
    source: str,
    kind: str,
    symbols: Sequence[str],
    start: date | None,
    end: date | None,
    *,
    now: datetime | None = None,
    mic: str = DEFAULT_MIC,
) -> FetchPlan:
    """The requests ``fetch`` would make with the shipped adapter of ``source`` (``tiingo`` or
    ``massive``), as that adapter plans them: sessions not closed at ``now`` are never
    requested."""
    from market_data.adapters import massive, tiingo

    now = now or datetime.now(UTC)
    if kind not in FETCH_KINDS:
        raise ValueError(f"fetch kind must be one of {FETCH_KINDS}, got {kind!r}")
    names = list(dict.fromkeys(symbols))
    if kind != "symbols":
        if start is None:
            raise ValueError(f"{source} {kind} need a start date (--date or --from/--to)")
        end = start if end is None else end
        if start > end:
            raise ValueError(f"start {start.isoformat()} is after end {end.isoformat()}")
    requests: list[PlannedRequest] = []
    if source == tiingo.SOURCE_CODE:
        if kind != "prices":
            raise ValueError("Tiingo is fetched as kind 'prices' (actions ride on that payload)")
        if not names or WHOLE_MARKET_SYMBOL in names:
            raise ValueError("Tiingo prices are fetched per symbol: pass --symbols")
        assert start is not None and end is not None
        closed = _closed_sessions(mic, start, end, now)
        if closed:
            requests = [PlannedRequest(n, kind, start, closed[-1]) for n in names]
        quota = (
            f"{len(requests)} request(s) of Tiingo's free plan ({tiingo.FREE_PLAN_PER_HOUR} an "
            f"hour, rolling; {tiingo.FREE_PLAN_PER_DAY} a day; "
            f"{tiingo.FREE_PLAN_UNIQUE_SYMBOLS_PER_MONTH} distinct symbols a month), "
            f"{len(requests)} distinct symbol(s)"
        )
        return FetchPlan(source, tuple(requests), quota)
    if source != massive.SOURCE_CODE:
        raise ValueError(f"no fetch plan for source {source!r}: expected 'tiingo' or 'massive'")
    whole = names in ([], [WHOLE_MARKET_SYMBOL])
    if not whole and WHOLE_MARKET_SYMBOL in names:
        raise ValueError(f"{WHOLE_MARKET_SYMBOL!r} cannot be mixed with symbols")
    if kind != "prices" and not whole:
        raise ValueError(f"Massive {kind} are fetched whole-market: pass no symbols")
    if kind == "symbols":
        requests = [PlannedRequest(WHOLE_MARKET_SYMBOL, kind, None, None)] * 2
    else:
        assert start is not None and end is not None
        oldest = now.astimezone(UTC).date() - timedelta(days=massive.DEFAULT_MAX_HISTORY_DAYS)
        if start < oldest:
            raise ValueError(
                f"start {start.isoformat()} is before {oldest.isoformat()}, outside the free "
                f"plan's {massive.DEFAULT_MAX_HISTORY_DAYS} days of history"
            )
        if kind == "actions":
            requests = [PlannedRequest(WHOLE_MARKET_SYMBOL, kind, start, end)] * 2
        elif whole:
            requests = [
                PlannedRequest(WHOLE_MARKET_SYMBOL, kind, d, d)
                for d in _closed_sessions(mic, start, end, now)
            ]
        else:
            closed = _closed_sessions(mic, start, end, now)
            if closed:
                requests = [PlannedRequest(n, kind, start, closed[-1]) for n in names]
    seconds = math.ceil(len(requests) * 60 / massive.FREE_PLAN_RPM)
    quota = (
        f"at least {len(requests)} request(s) at {massive.FREE_PLAN_RPM} a minute (the free "
        f"plan): about {seconds} s, more when a list pages"
    )
    return FetchPlan(source, tuple(requests), quota)


def fetch(
    adapter: Adapter,
    kind: str,
    symbols: Sequence[str],
    start: date | None,
    end: date | None,
    *,
    archive: RawArchive,
    run_id: str,
    started_at: datetime,
    progress: Callable[[int, FetchResult], None] | None = None,
) -> StepResult:
    """Fetch into the archive (always a write: the dry run is ``plan_fetch``). Each result is
    archived as it arrives; when the adapter raises, the results so far (its ``error`` result
    included) are archived and the exception propagates."""
    mine = MemoryArchive()
    for i, result in enumerate(adapter.fetch(kind, symbols, start, end), start=1):
        archive.put(result)
        mine.put(result)
        if progress is not None:
            progress(i, result)
    code = adapter.source_code
    fetched = [r for s in mine.symbols(code, kind) for r in mine.history(code, s, kind)]
    logs = {kind: build_fetch_log(mine, adapter, code, kinds=(kind,))}  # type: ignore[arg-type]
    summary = summarize_safely(
        run_id,
        started_at=started_at,
        fetch_logs=logs,
        kept_out={code: kept_out_counts(adapter, fetched)},
    )
    statuses: dict[str, int] = {}
    for r in fetched:
        statuses[r.status] = statuses.get(r.status, 0) + 1
    counts = {"fetches": len(fetched), **dict(sorted(statuses.items()))}
    recorded = sum(((summary.fetches or {}).get(kind) or {}).values())
    extra = () if recorded else (FETCHES_NOT_RECORDED,)
    return StepResult("fetch", summary, True, code, counts, kind=kind, extra_reasons=extra)


# --- map ----------------------------------------------------------------------------------------


def _with_source(table: pa.Table, code: str) -> pa.Table:
    return table.append_column("source_code", pa.array([code] * table.num_rows, pa.string()))


def archive_observations(archive: RawArchive, adapter: Adapter) -> pa.Table | None:
    """Identifier observations of the source's archived ``symbols`` fetches
    (``mapping.OBSERVATION_INPUT_SCHEMA``); None when it has none.

    A source may fetch several lists (Massive: the active and the inactive tickers); the
    adapter's optional ``symbols_list(result)`` names a fetch's list (absent, or None for a
    fetch: one list, which then counts as the same list as any other). A fetch is *current*
    when no newer fetch of its list was archived. Per (source, symbol, scheme, value), the rows
    of the latest fetch holding it are kept, plus those of every current fetch holding it: an
    older fetch of one list (an "active" sighting archived before the delisting) never stands
    next to a newer fetch of that list, while the other list's sighting stays (a recycled
    ticker: the active holder's open label next to the dead holder's dated one), whichever list
    was archived first."""
    code = adapter.source_code
    schema = _mapping.OBSERVATION_INPUT_SCHEMA
    entries = [
        e
        for symbol in archive.symbols(code, "symbols")
        for e in archive.history_with_refs(code, symbol, "symbols")
        if e.result.status in ROW_STATUSES
    ]
    if not entries:
        return None
    entries.sort(key=lambda e: (e.result.fetched_at.astimezone(UTC), e.archive_ref))
    which = getattr(adapter, "symbols_list", None)
    lists = [which(e.result) if callable(which) else None for e in entries]
    newer: set[str | None] = set()
    current = [False] * len(entries)
    for i in range(len(entries) - 1, -1, -1):  # newest first
        # an unnamed list is every list: any newer fetch replaces it, it replaces any older one
        current[i] = not newer if lists[i] is None else not ({None, lists[i]} & newer)
        newer.add(lists[i])
    fetched = [_with_source(adapter.parse(e.result), code) for e in entries]
    rows = [t.select(schema.names).to_pylist() for t in fetched]
    latest_holder: dict[tuple, int] = {}
    for i, part in enumerate(rows):
        for r in part:
            latest_holder[(r["source_code"], r["source_symbol"], r["id_scheme"], r["id_value"])] = i
    kept = [
        r
        for i, part in enumerate(rows)
        for r in part
        if current[i]
        or latest_holder[(r["source_code"], r["source_symbol"], r["id_scheme"], r["id_value"])] == i
    ]
    return pa.Table.from_pylist(kept, schema=schema)


def archive_spans(archive: RawArchive, adapter: Adapter) -> pa.Table:
    """``mapping.SPAN_SCHEMA`` per series of the source's archived prices: per-symbol fetches
    through their fetch log, whole-market fetches through the dates of their rows."""
    code = adapter.source_code
    log = build_fetch_log(archive, adapter, code, kinds=("prices",))
    own = log.filter(pc.not_equal(log["source_symbol"], WHOLE_MARKET_SYMBOL))
    spans = [_mapping.spans_from_fetch_log(own)]
    for result in archive.history(code, WHOLE_MARKET_SYMBOL, "prices"):
        if result.status in ROW_STATUSES:
            rows = adapter.parse(result).select(["source_symbol", "valid_date"])
            spans.append(_mapping.spans_from_dates(_with_source(rows, code)))
    return _mapping.combine_spans(*spans)


def saved_declarations(paths: Iterable[Path | str]) -> list[SourceInfo]:
    """The declarations kept in history-load run directories (``DECLARATION_FILE``)."""
    return [i for p in paths for i in infos_from_table(pq.read_table(p)).values()]


def _map_declarations(
    published: Mapping[str, SourceInfo], extra: Iterable[SourceInfo]
) -> dict[str, SourceInfo]:
    """What the map step declares by code: ``extra`` (a history load's, maybe not published
    yet) for a code the store has not published, else the store's; the installed ones win
    (their terms are the code's, a changed one lands as a new vintage)."""
    return {**{i.code: i for i in extra}, **published, **declarations()}


def openfigi_series(
    observations: pa.Table | None,
    spans: pa.Table,
    *,
    sources: Mapping[str, SourceInfo | None] | None = None,
) -> list[tuple[str, str]]:
    """Series worth an OpenFIGI job: a span, no composite observation, a code declared in
    ``sources`` (the declarations by code; default: the installed ones) and not export-dated
    (``origin == "file"``: a history file's members map through their own composite FIGIs).
    Fails closed: a code ``sources`` does not declare (absent, or None) is never sent, nor is
    a file code, so a history's tokens never leave the host."""
    declared = declarations() if sources is None else sources
    ask = {c for c, info in declared.items() if info is not None and info.origin != "file"}
    composite = set()
    if observations is not None and observations.num_rows:
        rows = observations.filter(pc.equal(observations["id_scheme"], "composite_figi"))
        composite = set(
            zip(*(rows[c].to_pylist() for c in ("source_code", "source_symbol")), strict=True)
        )
    series = zip(*(spans[c].to_pylist() for c in ("source_code", "source_symbol")), strict=True)
    return sorted(s for s in series if s not in composite and s[0] in ask and s[1] != "*")


def _codes_of(*tables: pa.Table | None) -> set[str]:
    """The source codes ``tables`` carry: their ``source_code`` column, and the code prefix of
    their ``source_symbol`` mapping rows (``<code>:<symbol>``)."""
    codes: set[str] = set()
    for t in tables:
        if t is None or not t.num_rows:
            continue
        codes.update(c for c in pc.unique(t["source_code"]).to_pylist() if c is not None)
        if "id_scheme" in t.column_names:
            rows = t.filter(pc.equal(t["id_scheme"], _mapping.SYMBOL_SCHEME))
            codes.update(v.partition(":")[0] for v in pc.unique(rows["id_value"]).to_pylist())
    return codes


def map_identifiers(
    *,
    observations: Sequence[pa.Table],
    spans: Sequence[pa.Table],
    existing: pa.Table | None,
    run_id: str,
    started_at: datetime,
    write: bool,
    manual: pa.Table | None = None,
    figi_client: Any = None,
    listings_client: Any = None,
    landing: Path | None = None,
    reports: Path | str | None = None,
    load_time: datetime | None = None,
    published: Mapping[str, SourceInfo] | None = None,
    extra: Iterable[SourceInfo] = (),
) -> StepResult:
    """``build_mapping`` over the inputs (see the module docstring). ``figi_client``: an
    ``OpenFigiClient`` to ask for the series ``openfigi_series`` selects (None: no request).
    ``published``: the store's declarations; ``extra``: declarations the store may not hold yet
    (the history load's, ``saved_declarations``). Together with the installed ones they say
    which codes are export-dated (``origin == "file"``) and are what lands with the batch.
    A code that ``observations``, ``spans`` or ``existing`` carry and none of them declares:
    ``UndeclaredSourceError`` before any OpenFIGI job or write (dry run included): without its
    declaration a file code would be taken for an adapter's (its tokens sent to OpenFIGI, its
    labels re-dated)."""
    declared = _map_declarations(published or {}, extra)
    sources: dict[str, SourceInfo | None] = dict(declared)
    if write and (landing is None or reports is None):
        raise ValueError("map --write needs a landing root and a reports directory")
    missing = _codes_of(*observations, *spans, existing) - set(declared)
    if missing:
        raise UndeclaredSourceError(missing)
    # each input cast on its own: the history load's and the archive's schemas differ in
    # nullability, which concat_tables refuses
    schema = _mapping.OBSERVATION_INPUT_SCHEMA
    obs = (
        pa.concat_tables([t.select(schema.names).cast(schema) for t in observations])
        if observations
        else None
    )
    # always a table (empty without spans): a symbol only listed, never priced, is then no
    # series (``mapping.LISTED_NOT_PRICED``)
    span = _mapping.combine_spans(*spans)
    figi = None
    asked = offered = 0
    if figi_client is not None:
        series = openfigi_series(obs, span, sources=sources)
        offered = len(series)
        if series:
            # a client that sends only part of the jobs (a per-run cap) says how many it sent
            before = getattr(figi_client, "asked", None)
            answers = figi_client.map([us_ticker_job(sym) for _, sym in series])
            after = getattr(figi_client, "asked", None)
            asked = offered if before is None or after is None else after - before
            figi = figi_results(series, answers)
    result = _mapping.build_mapping(
        obs,
        figi,
        existing=existing,
        load_time=load_time or datetime.now(UTC),
        spans=span,
        manual=manual,
        sources=sources,
    )
    listed = {"listings_jobs": 0, "listings_rows": 0, "listings_mismatched": 0,
              "listings_unanswered": 0}  # fmt: skip
    if listings_client is not None:
        # exchange-qualified tickers: over the published rows and this run's (spec chantier 4)
        both = [t for t in (existing, result.identifiers) if t is not None and t.num_rows]
        combined = (
            pa.concat_tables([t.select(result.identifiers.schema.names).cast(
                result.identifiers.schema) for t in both])
            if both else result.identifiers
        )  # fmt: skip
        pairs = _listings.composite_jobs(combined)
        answers = (
            listings_client.map([_listings.composite_job(f) for _, f in pairs]) if pairs else []
        )
        found = _listings.qualified_tickers(
            pairs, answers, combined, load_time=load_time or datetime.now(UTC)
        )
        result = replace(result, identifiers=pa.concat_tables([result.identifiers, found.rows]))
        listed = {
            "listings_jobs": len(pairs),
            "listings_rows": found.rows.num_rows,
            "listings_mismatched": found.mismatched,
            "listings_unanswered": found.unanswered,
        }
    written = None
    run = None
    if write:
        assert landing is not None and reports is not None
        written = _write(
            [(INSTRUMENT_IDENTIFIERS, result.identifiers)],
            landing=landing,
            run_id=run_id,
            declared=declared,
            published=published or {},
        )
        run = _run_dir(reports, run_id)
        for name in ("unresolved", "ambiguous", "changed", "labels_left_out", "listed_not_priced"):
            pq.write_table(getattr(result, name), run / f"mapping_{name}.parquet")
    summary = summarize_safely(run_id, started_at=started_at, mapping=result, written=written)
    counts = {
        "identifiers": result.identifiers.num_rows,
        "minted": len(result.minted),
        "unresolved": result.unresolved.num_rows,
        "ambiguous": result.ambiguous.num_rows,
        "changed": result.changed.num_rows,
        "listed_not_priced": result.listed_not_priced.num_rows,
        "openfigi_jobs": asked,  # jobs sent
        "openfigi_offered": offered,  # jobs the map had for OpenFIGI (sent or not)
        **listed,
    }
    return StepResult("map", summary, write, None, counts, run)


# --- index-reference ----------------------------------------------------------------------------


def _news(table: pa.Table, previous: pa.Table | None, contract: Contract) -> pa.Table:
    """The rows of ``table`` that differ from the latest published version of their natural key
    (every column but ``known_at``; none published: every row): an identical rerun writes none."""
    if previous is None or not previous.num_rows or not table.num_rows:
        return table
    schema = contract.schema
    prior = latest(previous.select(schema.names).cast(schema), contract.natural_key)
    key = contract.natural_key
    compared = [c for c in schema.names if c != "known_at"]
    published = {tuple(r[c] for c in key): r for r in prior.to_pylist()}

    def new(row: Mapping[str, Any]) -> bool:
        old = published.get(tuple(row[c] for c in key))
        return old is None or any(old[c] != row[c] for c in compared)

    return table.filter(pa.array([new(r) for r in table.to_pylist()], pa.bool_()))


def index_reference(
    export_dir: Path | str,
    public_changes: Sequence[Path],
    *,
    run_id: str,
    started_at: datetime,
    write: bool,
    landing: Path | None = None,
    reports: Path | str | None = None,
    salt: bytes,
    horizon_years: int = DEFAULT_HORIZON_YEARS,
    previous_calendar: pa.Table | None = None,
    previous_changes: pa.Table | None = None,
    load_time: datetime | None = None,
    published: Mapping[str, SourceInfo] | None = None,
    name_threshold: float = DEFAULT_NAME_THRESHOLD,
) -> StepResult:
    """The review calendar and the confirmed dated changes of a history export's indices (see
    the module docstring). ``public_changes``: CSV files (``index_changes.read_public_changes``).
    ``salt``: the export's token salt (``load-history``'s). ``previous_calendar`` /
    ``previous_changes``: the published ``index_calendar`` / ``index_changes`` rows (none: every
    row is new, and no event is retired). ``published``: the store's declarations."""
    from market_data.adapters.file import FileHistory

    if write and (landing is None or reports is None):
        raise ValueError("index-reference --write needs a landing root and a reports directory")
    if not public_changes:
        raise ValueError("index-reference needs at least one public changes file")
    if isinstance(horizon_years, bool) or not isinstance(horizon_years, int) or horizon_years < 0:
        raise ValueError("horizon_years must be a non-negative int")
    load = (load_time or datetime.now(UTC)).astimezone(UTC)
    history = FileHistory(export_dir, salt=salt)
    snapshots = history.labelled("index_snapshots")
    if snapshots is None:
        snapshots = pa.table(
            {"index": pa.array([], pa.string()), "date": pa.array([], pa.date32()),
             "member_id": pa.array([], pa.string())}
        )  # fmt: skip
    securities = history.labelled("securities")
    assert securities is not None  # a required file
    if "last_ticker" not in securities.column_names:
        securities = securities.append_column(
            "last_ticker", pa.nulls(securities.num_rows, pa.string())
        )
    found = set(pc.unique(snapshots["index"]).to_pylist())
    ruled = sorted(found & set(RULES))
    calendar = INDEX_CALENDAR.schema.empty_table()
    if ruled:
        of_ruled = snapshots.filter(pc.is_in(snapshots["index"], pa.array(ruled)))
        first = pc.min(of_ruled["date"]).as_py()
        calendar = calendar_table(
            source_code=CALENDAR_SOURCE,
            start=date(first.year, 1, 1),
            end_year=load.year + horizon_years,
            load_time=load,
            indices=ruled,
            previous=previous_calendar,
        )
    calendar = _news(calendar, previous_calendar, INDEX_CALENDAR)

    public = pa.concat_tables([read_public_changes(Path(p)) for p in public_changes])
    confirmed = confirm_changes(
        public, snapshots, securities, today=load.date(), name_threshold=name_threshold
    )
    changes = changes_table(
        confirmed.confirmed,
        source_code=CHANGES_SOURCE,
        snapshot_source_code=history.source_code,
        salt=salt,
        load_time=load,
        previous=previous_changes,
        indices=sorted(found),
    )
    changes = _news(changes, previous_changes, INDEX_CHANGES)

    written = None
    run = None
    if write:
        assert landing is not None and reports is not None
        run = _run_dir(reports, run_id)
        pq.write_table(confirmed.counts, run / INDEX_COUNTS_FILE)
        pq.write_table(confirmed.confirmed, run / INDEX_CONFIRMED_FILE)
        written = _write(
            ((INDEX_CALENDAR, calendar), (INDEX_CHANGES, changes)),
            landing=landing,
            run_id=run_id,
            declared=declarations(),
            published=published or {},
            known_at=load,
        )
    summary = summarize_safely(run_id, started_at=started_at, written=written)
    totals = {
        c: sum(confirmed.counts[c].to_pylist())
        for c in ("confirmed", "public_duplicates", "public_unconfirmed")
    }
    counts = {
        "indices": len(ruled),
        "unruled_indices": len(found) - len(ruled),
        "calendar": calendar.num_rows,
        "changes": changes.num_rows,
        "public_rows": public.num_rows,
        **totals,
        "transitions_unconfirmed": sum(confirmed.counts["transitions_unconfirmed"].to_pylist()),
    }
    return StepResult("index-reference", summary, write, None, counts, run)


# --- compositions (chantier 7) -------------------------------------------------------------------


@dataclass(frozen=True)
class CompositionReport:
    """What a ``compositions`` run says of each index (index code -> ...)."""

    # good | list_late | list_early | renamed | conflict | refused (``timeline.Outcome``), or
    # unavailable (a page not read in this run: the archived one is used) | error (no page at all)
    status: Mapping[str, str]
    # ("+LNG", "-ARE"): the last session's; an earlier one's, brought late: "+LNG 2026-12-18"
    changes: Mapping[str, tuple[str, ...]]
    conflict_sessions: Mapping[str, int]  # sessions since the conflict began (0: none, or tonight)
    unresolved: int  # memberships without instrument, past ones included
    # year -> its members, and how many of them have no instrument (``step.members_by_year``)
    members_by_year: Mapping[str, Mapping[int, tuple[int, int]]]
    # published entries and exits moved to another date or taken back, with their dates
    withdrawn: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    unusable: tuple[str, ...] = ()  # the indices whose newest page was read, and cannot be used
    # the first composition of the store, where it is after the first date asked (``--rebuild``)
    short: Mapping[str, date] = field(default_factory=dict)
    reasons: tuple[str, ...] = ()  # the step-level ones
    problems: tuple[str, ...] = field(default=(), repr=False)  # why a page was not used
    unresolved_today: tuple[str, ...] = field(default=(), repr=False)  # private: current members
    # the links again, after a map: from the new identifiers and a clock later than the run's.
    # None: the rows of an index are lost, leave the links alone
    link_again: Callable[[pa.Table, datetime], Links] | None = field(default=None, repr=False)


def _by_year(worked: _compositions.Worked) -> dict[str, dict[str, dict[str, int]]]:
    return {
        code: {
            str(year): {"members": members, "unresolved": unresolved}
            for year, (members, unresolved) in years.items()
        }
        for code, years in worked.by_year.items()
    }


def _composition_detail(worked: _compositions.Worked) -> dict[str, Any]:
    """The private record of a run: the pages used, and every name behind the counts."""

    def lines(changes: Iterable[Any]) -> list[str]:
        return [f"{c.effective} {c.kind} {c.symbol}" for c in changes]

    indices = {}
    for code, index in worked.indices.items():
        indices[code] = {
            "status": index.status,
            "conflict_sessions": index.conflict_sessions,
            "pages": [
                {"title": title, "revision": revision, "read_at": at.isoformat()}
                for title, revision, at in index.pages
            ],
            "problems": list(index.problems),
            "changes": list(index.changes),
            "withdrawn": list(index.withdrawn),
        }
        if (outcome := index.outcome) is not None:
            indices[code] |= {
                "outcome": outcome.status,
                "differences_with_the_list": list(outcome.differences),
                "applied": lines(outcome.applied),
                "set_aside": lines(outcome.set_aside),
                "undated_entries": [f"{m.added} {m.symbol}" for m in outcome.undated],
            }
    return {
        "clock": worked.clock.isoformat(),
        "indices": indices,
        "members_by_year": _by_year(worked),
        "unresolved": [
            [symbol, first.isoformat(), None if end is None else end.isoformat()]
            for symbol, first, end in worked.links.unresolved
        ],
    }


def _composition_batches(snapshots: pa.Table, max_rows: int | None) -> list[pa.Table]:
    """``snapshots`` in batches of at most ``max_rows`` rows, the newest dates first. A composition
    is never cut (a longer one is a batch of its own): each batch is published by itself, and a
    reader between two would see half of the members. The newest first, because a run killed on the
    way then leaves a store that goes on from today: ``--rebuild`` completes the past at its own
    dates of knowledge, while a store left in the past would know every later date only now."""
    if max_rows is None or snapshots.num_rows <= max_rows:
        return [snapshots]
    if max_rows < 1:
        raise ValueError("max_batch_rows must be >= 1")
    order = [("valid_date", "descending"), ("index_code", "ascending")]
    rows = snapshots.sort_by([*order, ("source_symbol", "ascending")])
    sizes = rows.group_by(["valid_date", "index_code"], use_threads=False).aggregate(
        [("source_symbol", "count")]
    )
    batches, start, stop = [], 0, 0
    for size in sizes["source_symbol_count"].to_pylist():  # in the order of the rows
        if stop > start and stop + size - start > max_rows:
            batches.append(rows.slice(start, stop - start))
            start = stop
        stop += size
    return [*batches, rows.slice(start, stop - start)]


def compositions(
    rules: Sequence[IndexPages],
    *,
    client: WikipediaClient | None,
    archive: PageArchive,
    snapshots: pa.Table,
    changes: pa.Table,
    identifiers: pa.Table,
    published: Mapping[str, SourceInfo],
    corrections: Sequence[Correction],
    daily_code: str,
    since: date,
    now: Callable[[], datetime],
    run_id: str,
    write: bool,
    landing: Path | None,
    reports: Path | None,
    lag_sessions: int = 5,
    refresh_days: int = 7,
    rebuild: bool = False,
    max_batch_rows: int | None = None,
) -> tuple[StepResult, CompositionReport]:
    """The compositions of ``rules``' indices (see the module docstring and
    ``compositions.step``). ``client``: None computes on the archived pages only, as a dry run
    does. ``snapshots``, ``changes`` and ``identifiers``: the store's rows, every index and
    source; no batch of these three tables may wait in the landing, its rows would be worked out a
    second time with another date of knowledge. ``corrections``: all of them. ``daily_code``: the
    source whose mapping says which instrument a ticker is. ``since``: the first date of a first
    build. ``now``: the clock, read again once the pages are there. ``max_batch_rows``: above it
    the compositions land in several batches (``_composition_batches``).

    A page that is refused, late or wrong degrades the step, never fails it."""
    if write and (landing is None or reports is None):
        raise ValueError("compositions --write needs a landing root and a reports directory")
    if client is not None and not write:
        raise ValueError("a dry run asks nothing of Wikipedia: no client without write")
    started = now()
    worked = _compositions.work_out(
        rules,
        client=client,
        archive=archive,
        snapshots=snapshots,
        changes=changes,
        identifiers=identifiers,
        corrections=corrections,
        daily_code=daily_code,
        since=since,
        now=now,
        lag_sessions=lag_sessions,
        refresh_days=refresh_days,
        rebuild=rebuild,
        trace=write,
    )
    written = run = None
    if write:
        assert landing is not None and reports is not None
        run = _run_dir(reports, run_id)
        detail = json.dumps(_composition_detail(worked), indent=2) + "\n"
        (run / COMPOSITIONS_FILE).write_text(detail, encoding="utf-8")
        written = _write(
            # the links first: they are nothing without a composition, which would be unresolved
            # without them
            (
                (INSTRUMENT_IDENTIFIERS, worked.links.rows),
                *(
                    (INDEX_SNAPSHOTS, batch)
                    for batch in _composition_batches(worked.snapshots, max_batch_rows)
                ),
                (INDEX_CHANGES, worked.changes),
            ),
            landing=landing,
            run_id=run_id,
            declared={**published, **declarations()},
            published=published,
            known_at=worked.clock,
        )
    indices = worked.indices
    reasons = {
        COMPOSITION_CONFLICT: any(i.status in _compositions.BLOCKED for i in indices.values()),
        WIKIPEDIA_UNAVAILABLE: any(
            i.unavailable or i.status == _compositions.ERROR for i in indices.values()
        ),
        WIKIPEDIA_UNUSABLE: any(i.unusable for i in indices.values()),
    }
    report = CompositionReport(
        status={code: i.status for code, i in indices.items()},
        changes={code: i.changes for code, i in indices.items() if i.changes},
        conflict_sessions={code: i.conflict_sessions for code, i in indices.items()},
        unresolved=len(worked.links.unresolved),
        members_by_year=worked.by_year,
        withdrawn={code: i.withdrawn for code, i in indices.items() if i.withdrawn},
        unusable=tuple(code for code, i in indices.items() if i.unusable),
        short={code: i.short for code, i in indices.items() if i.short},
        reasons=tuple(reason for reason, holds in reasons.items() if holds),
        problems=tuple(f"{code}: {p}" for code, i in indices.items() for p in i.problems),
        unresolved_today=_compositions.unresolved_today(worked.links, worked.clock),
        link_again=worked.link_again,
    )
    counts = {
        "requests": worked.requests,
        "snapshots": worked.snapshots.num_rows,
        "changes": worked.changes.num_rows,
        "links": worked.links.rows.num_rows,
        "withdrawn": sum(map(len, report.withdrawn.values())),
        "conflict_sessions": max(report.conflict_sessions.values(), default=0),
        "unresolved_members": report.unresolved,
        "unresolved_today": len(report.unresolved_today),
    }
    # a note, not a reason: what is published is right, its past is missing
    short = {"history_cut_short": f"{','.join(report.short)}(--rebuild)"} if report.short else {}
    result = StepResult(
        "compositions",
        summarize_safely(run_id, started_at=started, written=written),
        write,
        WIKIPEDIA,
        counts,
        run,
        extra_reasons=report.reasons,
        parameters=dict(report.status) | short,
        by_year=_by_year(worked),
    )
    return result, report


def compare_compositions(
    rules: Sequence[IndexPages],
    *,
    archive: PageArchive,
    snapshots: pa.Table,
    changes: pa.Table,
    identifiers: pa.Table,
    published: Mapping[str, SourceInfo],
    corrections: Sequence[Correction],
    daily_code: str,
    since: date,
    now: Callable[[], datetime],
    run_id: str,
    write: bool,
    reports: Path | None,
    lag_sessions: int = 5,
) -> StepResult:
    """Every composition of the file sources since ``since`` against Wikipedia's of the same date
    (``compositions.compare``). Asks nothing and lands nothing: before the first composition the
    store holds, the walk back from the archived pages gives Wikipedia's side; from it on, what is
    published. The other arguments are those of ``compositions``.

    The counts by index and year are on the result, and on its record; ``write`` keeps the names in
    the private run directory (``COMPARISON_FILE``). A difference degrades nothing: it is for a
    person to read. Nothing to compare does."""
    if write and reports is None:
        raise ValueError("a comparison --write needs a reports directory")
    started = now()
    worked = _compositions.work_out(
        rules,
        client=None,
        archive=archive,
        snapshots=snapshots,
        changes=changes,
        identifiers=identifiers,
        corrections=corrections,
        daily_code=daily_code,
        since=since,
        now=now,
        lag_sessions=lag_sessions,
        refresh_days=0,
        rebuild=False,
        trace=False,
        past=True,
    )
    linked = pa.concat_tables([identifiers, worked.links.rows])
    files = sorted(code for code, info in published.items() if info.origin == "file")
    days = {
        rule.index_code: _compare.compare(
            rule.index_code,
            worked.held.get(rule.index_code, {}),
            snapshots,
            linked,
            corrections,
            files,
            first=since,
            last=worked.clock.date(),
        )
        for rule in rules
    }
    by_year = {code: _compare.counts_by_year(each) for code, each in days.items()}
    done = [day for each in days.values() for day in each if day.compared]
    run = None
    if write:
        assert reports is not None
        run = _run_dir(reports, run_id)
        detail = json.dumps(_comparison_detail(worked, days, linked, since), indent=2) + "\n"
        (run / COMPARISON_FILE).write_text(detail, encoding="utf-8")
    indices = worked.indices.values()
    reasons = {
        COMPOSITION_CONFLICT: any(i.status in _compositions.BLOCKED for i in indices),
        WIKIPEDIA_UNAVAILABLE: any(i.status == _compositions.ERROR for i in indices),
        NOTHING_COMPARED: not done,
    }
    return StepResult(
        "compositions",
        summarize_safely(run_id, started_at=started),
        write,
        WIKIPEDIA,
        {
            "compared": len(done),
            "not_compared": sum(map(len, days.values())) - len(done),
            "identical": sum(1 for day in done if not day.differing),
            "median": median_high([day.differing for day in done] or [0]),
            "most": max((day.differing for day in done), default=0),
        },
        run,
        kind="compare",
        extra_reasons=tuple(reason for reason, holds in reasons.items() if holds),
        parameters={code: i.status for code, i in worked.indices.items()},
        by_year=by_year,
    )


def _comparison_detail(
    worked: _compositions.Worked,
    days: Mapping[str, Sequence[_compare.Compared]],
    identifiers: pa.Table,
    since: date,
) -> dict[str, Any]:
    """The names behind the counts: each composition that differs, and the pairs made by ticker with
    the first and the last date they were needed."""
    tickers = _compare.tickers(identifiers)
    out: dict[str, Any] = {}
    for code, each in days.items():
        pairs: dict[tuple[str, str], list[date]] = {}
        for day in each:
            for pair in day.by_ticker:
                pairs.setdefault(pair, []).append(day.day)
        out[code] = {
            "status": worked.indices[code].status,
            "problems": list(worked.indices[code].problems),
            "differences": [
                {
                    "date": day.day.isoformat(),
                    "source": day.source,
                    "only_file": [[who, *sorted(tickers.get(who, ()))] for who in day.only_file],
                    "file_without_instrument": list(day.unnamed),
                    "only_wikipedia": list(day.only_wikipedia),
                }
                for day in each
                if day.differing
            ],
            "not_compared": [day.day.isoformat() for day in each if not day.compared],
            "paired_by_ticker": [
                [symbol, instrument, min(on).isoformat(), max(on).isoformat()]
                for (symbol, instrument), on in sorted(pairs.items())
            ],
        }
    return {"clock": worked.clock.isoformat(), "since": since.isoformat(), "indices": out}


def mapped_symbols(identifiers: pa.Table, source_code: str) -> list[str]:
    """The source's symbols with a ``source_symbol`` mapping row (read latest) whose window is
    not empty: the mapped universe ``build`` is limited to."""
    if not identifiers.num_rows:
        return []
    rows = latest(identifiers, INSTRUMENT_IDENTIFIERS.natural_key)
    rows = rows.filter(pc.equal(rows["id_scheme"], _mapping.SYMBOL_SCHEME))
    prefix = f"{source_code}:"
    out = set()
    for r in rows.select(["id_value", "valid_date", "valid_to"]).to_pylist():
        if r["id_value"].startswith(prefix) and (
            r["valid_to"] is None or r["valid_to"] > r["valid_date"]
        ):
            out.add(r["id_value"][len(prefix) :])
    out.discard(WHOLE_MARKET_SYMBOL)
    return sorted(out)


# --- build --------------------------------------------------------------------------------------


def _keep_symbols(log: pa.Table, symbols: Sequence[str] | None) -> pa.Table:
    if symbols is None:
        return log
    wanted = pa.array(sorted({*symbols, WHOLE_MARKET_SYMBOL}), pa.string())
    return log.filter(pc.is_in(log["source_symbol"], value_set=wanted))


def _between(table: pa.Table, window: tuple[date, date] | None) -> pa.Table:
    """``table`` restricted to ``valid_date`` in the closed ``window`` (None: all of it)."""
    if window is None:
        return table
    lo, hi = window
    day = table["valid_date"]
    return table.filter(pc.and_(pc.greater_equal(day, lo), pc.less_equal(day, hi)))


def _overlapping(log: pa.Table, window: tuple[date, date] | None) -> pa.Table:
    """Fetch-log rows whose requested range overlaps the closed ``window``; a row without a
    requested range (a symbols list) is kept only when there is no window."""
    if window is None:
        return log
    lo, hi = window
    start, end = log["requested_from"], log["requested_to"]
    keep = pc.and_(pc.less_equal(start, hi), pc.greater_equal(end, lo))
    return log.filter(pc.fill_null(keep, False))


def _between_sessions(flags: pa.Table, window: tuple[date, date]) -> pa.Table:
    lo, hi = window
    day = flags["session_date"]
    return flags.filter(pc.and_(pc.greater_equal(day, lo), pc.less_equal(day, hi)))


def _quality_input(prices: pa.Table, first: date) -> pa.Table:
    """Prices before ``first`` reduced to each symbol's newest session (every vintage of it):
    what ``check_prices`` needs to judge a move onto the window's first session."""
    before = prices.filter(pc.less(prices["valid_date"], first))
    if not before.num_rows:
        return before
    newest = before.group_by("source_symbol").aggregate([("valid_date", "max")])
    newest = newest.rename_columns(["source_symbol", "newest"])
    joined = before.join(newest, keys="source_symbol")
    kept = joined.filter(pc.equal(joined["valid_date"], joined["newest"]))
    return kept.select(before.column_names).cast(prices.schema)


def build(
    adapter: Adapter,
    *,
    archive: RawArchive,
    symbols: Sequence[str] | None,
    run_id: str,
    started_at: datetime,
    write: bool,
    landing: Path | None = None,
    mic: str = DEFAULT_MIC,
    published: Mapping[str, SourceInfo] | None = None,
    sessions: tuple[date, date] | None = None,
    actions_window: tuple[date, date] | None = None,
    max_batch_rows: int | None = None,
) -> StepResult:
    """Contract tables of one source from the archive (see the module docstring). ``symbols``:
    the mapped universe (None: every archived symbol, a caller's explicit choice).
    ``published``: the store's declarations (the adapter's lands when it differs).

    ``sessions`` (first, last), closed: only the prices whose ``valid_date`` lies in it (every
    vintage of those rows) and the fetch-log rows whose requested range overlaps it are built
    out (the builders still read the whole archive). ``actions_window`` does the same for the
    actions' ex-dates (default: ``sessions``). Quality flags only the sessions of the window,
    each symbol's newest earlier price included as the previous close. ``max_batch_rows`` splits
    a larger table into several batches (see ``_write``)."""
    if write and landing is None:
        raise ValueError("build --write needs a landing root")
    code = adapter.source_code
    if actions_window is None:
        actions_window = sessions
    prices = build_prices(archive, adapter, symbols, mic=mic)
    actions = build_actions(archive, adapter, symbols, mic=mic)
    all_prices, all_actions = prices.table, actions.table
    if sessions is not None:
        prices = BuildResult(
            _between(prices.table, sessions),
            {
                reason: tuple(k for k in keys if sessions[0] <= k[1] <= sessions[1])
                for reason, keys in prices.dropped.items()
            },
        )
    actions = BuildResult(_between(actions.table, actions_window), actions.dropped)
    kinds = [k for k in FETCH_KINDS if archive.symbols(code, k)]
    logs = {
        k: _overlapping(
            _keep_symbols(build_fetch_log(archive, adapter, code, kinds=(k,)), symbols), sessions
        )
        for k in kinds
    }
    names = None if symbols is None else sorted({*symbols, WHOLE_MARKET_SYMBOL})
    fetched = (  # a generator: payloads are read one at a time
        r
        for k in kinds
        if k != "symbols"
        for s in (archive.symbols(code, k) if names is None else names)
        for r in archive.history(code, s, k)
    )
    quality = None
    vendor = vendor_adjusted(archive, adapter, symbols)
    if prices.table.num_rows:
        checked = prices.table
        if sessions is not None:
            checked = pa.concat_tables([_quality_input(all_prices, sessions[0]), checked])
        days = pc.min_max(checked["valid_date"]).as_py()
        quality = check_prices(
            checked,
            all_actions,  # an ex-date before the window can still excuse its first jump
            _sessions(mic, days["min"], days["max"]),
            vendor_adjusted=vendor,
        )
        if sessions is not None:
            quality = _between_sessions(quality, sessions)
    prices_log = logs.get("prices", FETCH_LOG.schema.empty_table())
    tables = (
        (PRICES, prices.table),
        (CORPORATE_ACTIONS, actions.table),
        (FETCH_LOG, prices_log),
    )
    written = None
    if write:
        assert landing is not None
        written = _write(
            tables,
            landing=landing,
            run_id=run_id,
            declared={**(published or {}), **declarations()},
            published=published or {},
            max_batch_rows=max_batch_rows,
        )
    summary = summarize_safely(
        run_id,
        started_at=started_at,
        builds={PRICES.name: prices, CORPORATE_ACTIONS.name: actions},
        kept_out={code: kept_out_counts(adapter, fetched)},
        quality=quality,
        fetch_logs=logs,
        written=written,
        unusable_cash=unusable_cash(actions.table),
    )
    counts = {c.name: t.num_rows for c, t in tables}
    if symbols is not None:
        counts["symbols"] = len(symbols)
    if vendor is not None and quality is not None:
        flagged = pc.equal(quality["check"], "vendor_divergence")
        counts["vendor_divergence"] = int(pc.sum(pc.cast(flagged, pa.int64())).as_py() or 0)
    rounding = getattr(adapter, "volume_rounding", None)  # a third-party adapter may have none
    # only a known rule goes on the label-free line (a third-party value is not trusted)
    parameters = {"volume_rounding": rounding} if rounding in VOLUME_ROUNDINGS else {}
    return StepResult("build", summary, write, code, counts, parameters=parameters)


def vendor_adjusted(
    archive: RawArchive, adapter: Adapter, symbols: Sequence[str] | None
) -> pa.Table | None:
    """The vendor's adjusted closes of the archived prices fetches (adapters with
    ``parse_vendor_adjusted``, Tiingo), for ``check_prices``' divergence check: per
    (symbol, date) the value of the latest fetch. None when the adapter has no such series."""
    parse = getattr(adapter, "parse_vendor_adjusted", None)
    if parse is None:
        return None
    code = adapter.source_code
    names = archive.symbols(code, "prices") if symbols is None else sorted(set(symbols))
    latest_value: dict[tuple[str, date], float] = {}
    entries = [e for n in names for e in archive.history_with_refs(code, n, "prices")]
    entries.sort(key=lambda e: (e.result.fetched_at.astimezone(UTC), e.archive_ref))
    for entry in entries:
        if entry.result.status not in ROW_STATUSES:
            continue
        for r in parse(entry.result).to_pylist():
            latest_value[(r["source_symbol"], r["valid_date"])] = r["adj_close"]
    keys = sorted(latest_value)
    return pa.table(
        {
            "source_symbol": pa.array([k[0] for k in keys], pa.string()),
            "valid_date": pa.array([k[1] for k in keys], pa.date32()),
            "adj_close": pa.array([latest_value[k] for k in keys], pa.float64()),
        }
    )


# --- report -------------------------------------------------------------------------------------


def _pieces(reports: Path | str) -> list[dict[str, Any]]:
    """Newest piece per (step, source, kind); a fetch piece dropped where a build piece of its
    source exists."""
    base = Path(reports) / RUNS_DIR
    newest: dict[tuple[str, str | None, str | None], dict[str, Any]] = {}
    if base.is_dir():
        for path in sorted(base.glob(f"*/{SUMMARY_FILE}")):
            data = json.loads(path.read_text(encoding="utf-8"))
            if data["step"] == "report":
                continue
            key = (data["step"], data["source"], data.get("kind"))
            newest[key] = data  # sorted by run id: newest last
    built = {source for step, source, _ in newest if step == "build"}
    # a history load whose manifest could not be read has no source: any later load supersedes it
    unread = newest.get(("load-history", None, None))
    if unread is not None and any(
        k[0] == "load-history"
        and k[1] is not None
        and d["summary"]["run_id"] > unread["summary"]["run_id"]
        for k, d in newest.items()
    ):
        del newest[("load-history", None, None)]
    return [
        d
        for (step, source, _), d in sorted(
            newest.items(), key=lambda kv: kv[1]["summary"]["run_id"]
        )
        if not (step == "fetch" and source in built)
    ]


def _merge(into: dict[str, Any], value: Mapping[str, Any]) -> None:
    for key, v in value.items():
        if isinstance(v, Mapping):
            _merge(into.setdefault(key, {}), v)
        elif isinstance(v, bool) or v is None or isinstance(v, (str, list)):
            into[key] = v
        else:
            into[key] = into.get(key, 0) + v


def shipped_adapter_classes() -> dict[str, type]:
    """Source code -> class of the provider adapters the CLI uses: Massive and Tiingo (a history
    file is no adapter of a fixed code: its manifest declares one)."""
    from market_data.adapters import massive, tiingo

    return {
        massive.SOURCE_CODE: massive.MassiveAdapter,
        tiingo.SOURCE_CODE: tiingo.TiingoAdapter,
    }


def corroborating_codes(
    declared: Mapping[str, SourceInfo | None], adapters: Mapping[str, Any] | None = None
) -> frozenset[str]:
    """``quality.fetch_coverage``'s ``corroborating_sources``: the codes ``declared`` with
    ``origin == "file"`` (a history file's windows end at its last filed price, its fetch log
    at the export: ``FileHistory.corroborates_delisting``), plus the codes (keys) of
    ``adapters`` (instances or classes; default ``shipped_adapter_classes``) declaring
    ``corroborates_delisting`` true (absent: false; see ``adapters.base.Adapter``)."""
    adapters = shipped_adapter_classes() if adapters is None else adapters
    files = _mapping.export_dated_codes(declared)
    return files | frozenset(
        code for code, a in adapters.items() if getattr(a, "corroborates_delisting", False) is True
    )


def store_coverage(
    store: Any,
    *,
    index_code: str,
    as_of: datetime,
    precedence: Sequence[str] = (),
    snapshot_precedence: Sequence[str] = (),
    staleness_days: int = DEFAULT_STALENESS_DAYS,
    max_missing_share: float = DEFAULT_MAX_MISSING_SHARE,
    min_delisting_gap_sessions: int = DEFAULT_MIN_DELISTING_GAP_SESSIONS,
    mic: str = DEFAULT_MIC,
    corroborating_sources: Iterable[str] | None = None,
    membership_dates: Literal["snapshot", "reference"] = "snapshot",
) -> CoverageResult:
    """The store's coverage of ``index_code`` as known at ``as_of``: ``load_market_inputs``
    (every source), ``membership_intervals`` and ``unresolved_members`` (``snapshot_precedence``,
    ``staleness_days``), ``resolve_prices`` (``precedence``), ``quality.fetch_coverage`` of the
    published (prices) fetch log, then ``coverage`` over the sessions from the first membership
    date to the last one closed at ``as_of`` (a session still open is left out). No membership
    (or no closed session) at all: an empty result that does not pass (the report's
    ``coverage_empty``). ``corroborating_sources``: the source codes passed to
    ``fetch_coverage`` (its rule 6: windows ending at an export date corroborate a delisting);
    None, ``corroborating_codes`` of the store's declarations (``describe_sources``): the file
    sources; a code with rows in the store and no declaration is then an
    ``UndeclaredSourceError`` (declare it first: ``market-data declare``).
    ``membership_dates``: ``"snapshot"`` (default) dates each entry and exit at the snapshot;
    ``"reference"`` passes the inputs' ``calendar`` and ``changes`` to ``membership_intervals``
    and ``unresolved_members`` so each one is dated at its review or confirmed change."""
    if membership_dates not in ("snapshot", "reference"):
        raise ValueError(
            f"membership_dates must be 'snapshot' or 'reference', got {membership_dates!r}"
        )
    inputs = load_market_inputs(store, as_of=as_of)
    kw = dict(
        index_code=index_code,
        as_of=as_of,
        staleness_days=staleness_days,
        precedence=tuple(snapshot_precedence),
    )
    if membership_dates == "reference":
        kw.update(calendar=inputs.calendar, changes=inputs.changes)
    intervals = membership_intervals(inputs.snapshots, inputs.identifiers, **kw)
    first = pc.min(intervals["valid_from"]).as_py() if intervals.num_rows else None
    last = as_of.astimezone(UTC).date()
    cal = None
    if first is not None and first <= last:
        # only sessions closed at as_of: today's session is not over (nor published) yet
        cal = _sessions(mic, first, last)
        closed = pc.less_equal(cal["close_utc"], pa.scalar(as_of, cal["close_utc"].type))
        cal = cal.filter(closed)
    if cal is None or not cal.num_rows:
        return CoverageResult(
            COVERAGE_PER_MEMBER_SCHEMA.empty_table(),
            COVERAGE_PER_SESSION_SCHEMA.empty_table(),
            passed=False,
        )
    unresolved = unresolved_members(inputs.snapshots, inputs.identifiers, **kw)
    try:
        resolved = resolve_prices(
            inputs.prices, inputs.identifiers, as_of=as_of, precedence=tuple(precedence)
        )
    except ValueError:
        # the recipe's message quotes series (tokens, symbols): never shown on stderr
        raise ValueError(
            "several price sources (or conflicting series of one source) for one instrument "
            "and session: pass --precedence (or make that source's mapping windows disjoint)"
        ) from None
    if corroborating_sources is None:
        # an undeclared code would silently change the verdict (a file source's windows
        # corroborate delistings): refused, like the producers
        held = _codes_of(inputs.prices, inputs.fetch_log, inputs.identifiers)
        declared = describe_sources(store, present=sorted(held))
        missing = {c for c, info in declared.items() if info is None}
        if missing:
            raise UndeclaredSourceError(missing)
        corroborating_sources = corroborating_codes(declared)
    covered = fetch_coverage(
        inputs.fetch_log,
        inputs.identifiers,
        as_of=as_of,
        sessions=cal,
        corroborating_sources=frozenset(corroborating_sources),
    )
    return coverage(
        intervals,
        resolved,
        cal,
        covered,
        unresolved=unresolved,
        max_missing_share=max_missing_share,
        min_delisting_gap_sessions=min_delisting_gap_sessions,
    )


def report(
    reports: Path | str,
    *,
    run_id: str,
    started_at: datetime,
    write: bool,
    coverage_result: CoverageResult | None = None,
) -> StepResult:
    """Merge the newest pieces into one report (sections summed; an errored piece makes the
    report an error) with the store coverage when given (none: ``coverage_not_run``); with
    ``write``, ``write_report`` into ``reports``."""
    pieces = _pieces(reports)
    sections: dict[str, Any] = {}
    error = None
    for piece in pieces:
        data = piece["summary"]
        if data["error"]:
            error = data["error"]
        for name in _SUMMARY_SECTIONS:
            if data.get(name) is not None:
                _merge(sections.setdefault(name, {}), data[name])
    if "mapping" in sections:  # a map piece saved before this count existed
        sections["mapping"].setdefault("listed_not_priced", {})
    starts = [datetime.fromisoformat(p["summary"]["started_at"]) for p in pieces]
    if coverage_result is not None:
        sections["coverage"] = summarize(
            run_id, started_at=started_at, coverage=coverage_result
        ).coverage
    summary = RunSummary(
        run_id=run_id,
        started_at=min(starts) if starts else started_at,
        finished_at=datetime.now(UTC),
        error=error,
        coverage_required=True,
        **sections,
    )
    if write:
        write_report(summary, reports)
    counts = {"pieces": len(pieces)}
    return StepResult("report", summary, write, None, counts)


# --- profiles (chantier 6) ----------------------------------------------------------------------


class ProfileConflictsError(RuntimeError):
    """A catalogue entry failed a check: nothing of the catalogue is written (see conflicts)."""


@dataclass(frozen=True)
class ProfileInputs:
    """The public facts ``build_profiles`` checks a catalogue against."""

    ncen: pa.Table
    series_classes: pa.Table
    company_ciks: Mapping[str, str]
    forms_by_cik: Mapping[str, set[str]]
    figi_types: Mapping[str, str]
    uit_ciks: frozenset[str] = frozenset()


def gather_profile_inputs(
    entries: Sequence[CatalogEntry],
    sec: Any,
    figi_types_of: Callable[[Sequence[CatalogEntry]], Mapping[str, str]],
    *,
    ncen_quarters: Sequence[str],
    series_year: int,
) -> ProfileInputs:
    """SEC N-CEN data set, series/class file and company tickers, the EDGAR forms of the entries
    that are not open-end funds (trusts, pools, UITs), and OpenFIGI security types (composite
    FIGI → ``securityType``). Every SEC response is archived by ``sec`` before it is parsed."""
    tables, uit_ciks = [], set()
    for quarter in ncen_quarters:  # N-CEN is annual per fund: merge several quarterly sets
        ncen_zip = sec.fetch_ncen(quarter)
        tables.append(parse_ncen(ncen_zip))
        uit_ciks |= parse_ncen_uit_ciks(ncen_zip)
    ncen = merge_ncen(tables)
    series = parse_series_classes(sec.fetch_series_classes(series_year))
    ciks = parse_company_tickers(sec.fetch_company_tickers())
    forms: dict[str, set[str]] = {}
    for e in entries:
        cik = ciks.get(e.ticker)
        if e.legal_form != "open_end_fund" and cik and cik not in forms:
            forms[cik] = form_types(sec.fetch_submissions(cik))
    return ProfileInputs(
        ncen, series, ciks, forms, dict(figi_types_of(entries)), frozenset(uit_ciks)
    )


def catalog_first_sessions(prices: pa.Table, identifiers: pa.Table) -> dict[str, date]:
    """Instrument → its earliest priced session in ``prices`` over every mapped source series
    (``resolve_prices`` with every source present, first in code order)."""
    if not prices.num_rows:
        return {}
    codes = tuple(sorted(set(prices["source_code"].to_pylist())))
    resolved = resolve_prices(prices, identifiers, as_of=datetime.now(UTC), precedence=codes)
    if not resolved.num_rows:
        return {}
    firsts = resolved.group_by("instrument_id").aggregate([("session_date", "min")])
    return dict(
        zip(
            firsts["instrument_id"].to_pylist(), firsts["session_date_min"].to_pylist(), strict=True
        )
    )


def profiles(
    entries: Sequence[CatalogEntry],
    *,
    run_id: str,
    started_at: datetime,
    write: bool,
    landing: Path | None,
    reports: Path | str | None,
    inputs: ProfileInputs,
    identifiers: pa.Table,
    first_sessions: Mapping[str, date],
    published: Mapping[str, SourceInfo],
    previous: Mapping[str, pa.Table] | None = None,
    load_time: datetime | None = None,
    catalog_code: str = CATALOG_CODE,
) -> StepResult:
    """``instrument_profiles``, ``catalog_members`` and SEC identifier rows for the catalogue.

    All or nothing: one conflicting entry makes the step an ``error`` and nothing is written (the
    conflicts go to ``conflicts.parquet`` in the run directory when ``reports`` is given). Rows
    identical to their latest published version (``previous``: contract name → table) are not
    written again."""
    load = (load_time or datetime.now(UTC)).astimezone(UTC)
    built = build_profiles(
        entries,
        identifiers=identifiers,
        ncen=inputs.ncen,
        series_classes=inputs.series_classes,
        company_ciks=inputs.company_ciks,
        forms_by_cik=inputs.forms_by_cik,
        figi_types=inputs.figi_types,
        first_sessions=first_sessions,
        load_time=load,
        uit_ciks=inputs.uit_ciks,
        catalog_code=catalog_code,
    )
    previous = previous or {}
    tables = [
        (INSTRUMENT_PROFILES, _news(built.profiles, previous.get(INSTRUMENT_PROFILES.name),
                                    INSTRUMENT_PROFILES)),
        (CATALOG_MEMBERS, _news(built.members, previous.get(CATALOG_MEMBERS.name),
                                CATALOG_MEMBERS)),
        (INSTRUMENT_IDENTIFIERS, _news(built.identifiers,
                                       previous.get(INSTRUMENT_IDENTIFIERS.name),
                                       INSTRUMENT_IDENTIFIERS)),
    ]  # fmt: skip
    counts = {
        "entries": len(entries),
        "profiles": built.profiles.num_rows,
        "members": built.members.num_rows,
        "identifiers": built.identifiers.num_rows,
        "conflicts": built.conflicts.num_rows,
    }
    run = _run_dir(reports, run_id) if reports is not None else None
    if built.conflicts.num_rows:
        if run is not None:
            pq.write_table(built.conflicts, run / PROFILE_CONFLICTS_FILE)
        error = ProfileConflictsError(f"{built.conflicts.num_rows} catalogue conflict(s)")
        summary = summarize_safely(run_id, started_at=started_at, error=error)
        return StepResult("profiles", summary, write, None, counts, run)
    written = None
    if write:
        if landing is None:
            raise ValueError("profiles --write needs a landing root")
        written = _write(
            tables,
            landing=landing,
            run_id=run_id,
            declared=declarations(),
            published=published,
            known_at=load,
        )
    summary = summarize_safely(run_id, started_at=started_at, written=written)
    return StepResult("profiles", summary, write, None, counts, run)
