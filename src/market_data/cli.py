"""``market-data``: the operator's commands on the store host (a thin layer over ``pipeline``).

Every command is a dry run unless ``--write``: it computes what it can and writes nothing
(``fetch`` lists the requests it would make and the quota they would spend). Paths come from
flags, else the environment: ``--archive`` / ``MOF_MARKET_ARCHIVE`` (raw archive),
``--reports`` / ``MOF_MARKET_REPORTS`` (private run directories and reports, needed by every
``--write``), ``--landing`` / ``$OPEN_DATA_STORE_DATA_ROOT/landing`` (where batches are
dropped for the publisher), ``MOF_MARKET_TOKEN_SALT`` (history-file tokens),
``MOF_MARKET_MANUAL_MAPPING`` (reviewed manual mapping), ``MOF_MARKET_ADAPTERS`` (the provider
adapters allowed). Published identifiers are read from the store (``OPEN_DATA_STORE_DATA_ROOT`` and
``OPEN_DATA_STORE_CATALOG``) unless a Parquet file is given.

Commands:

- ``load-history --dir PATH [--previous-snapshots PARQUET]``: a history-file export. A snapshot
  already published that the export changes is restated at the load time; the published ones are
  read from the store when it is configured, unless ``--previous-snapshots`` gives them.
- ``declare (--from-manifest DIR | --installed CODE [CODE ...])``: only a ``sources`` batch: a
  history manifest's declaration, or installed ones (``pipeline.declarations``), for rows
  already published (no reload). Without ``--write`` it lists what it would land.
- ``fetch --source massive|tiingo [--kind K] [--date D | --from D --to D] [--symbols ...]``.
- ``map [--observations PARQUET ...] [--spans PARQUET ...] [--existing PARQUET | --no-existing
  [--allow-remint]] [--openfigi] [--listings]``: ``--listings`` asks OpenFIGI, once per
  instrument without one, the exchange of its composite FIGI and adds its exchange-qualified
  ticker (``resolve.listings``).
  Defaults to the newest history load's observations and spans, plus the
  archived symbols and prices of every allowed adapter; ``--no-existing`` is required for a
  first mapping (no published identifiers), so ids are never re-minted by accident; on a store
  that already holds identifiers it is refused unless ``--allow-remint`` (dangerous: every
  instrument gets a new id). ``--write`` is refused while an ``instrument_identifiers`` batch
  waits in the landing (its ids are not published yet: they would be minted a second time).
- ``build --source massive|tiingo [--identifiers PARQUET] [--all-symbols]``: limited to the
  source's mapped universe (``--all-symbols``: every archived symbol, an explicit choice).
- ``index-reference --export DIR --public-changes FILE [FILE ...] [--horizon-years N]``: the
  review calendar (``index_rules``) of the export's indices, from its first snapshot year to N
  years past today (default ``index_calendar.DEFAULT_HORIZON_YEARS``), and the public dated
  changes (CSV) confirmed against its snapshots (``index_public``), keyed on the tokens of
  ``load-history`` (same ``MOF_MARKET_TOKEN_SALT``). The published calendar and changes are read
  from the store when it is configured: moved events are retired, identical rows not written
  again. Reasons and references are published null; the confirmed detail and the counts per
  index and year go to the run directory; the line carries totals only. Run it after ``map``,
  before ``report``.
- ``compositions [--index SPX NDX] [--since D] [--from-archive] [--rebuild | --compare]``: the
  members of the two indices from their Wikipedia pages (``pipeline.compositions``), with the
  settings ``MOF_COMPOSITIONS_*`` of ``daily.config``. ``--write`` asks the pages (four requests,
  one at a time, ``MOF_WIKIPEDIA_USER_AGENT``) and lands what the store lacks; ``--from-archive``
  uses the archived pages only; ``--since`` is the first date of the first build, of no use later
  without ``--rebuild``, which walks back from today's list again. A dry run asks nothing: it names
  the pages a write would ask and computes on the archived ones. ``--write`` is refused while a
  batch of ``index_snapshots``, ``index_changes`` or ``instrument_identifiers`` waits in the
  landing. Two pages that disagree, or a page that is not available: exit 3. Run it after ``map``.
  ``--compare`` lands nothing and asks nothing: every composition of the file sources of the store
  against Wikipedia's of the same date, by instrument (``pipeline.compare_compositions``). The
  counts by index and year are printed; ``--write`` keeps them on the run's record, and the names in
  the private run directory. A difference is no failure; nothing to compare is: exit 3.
- ``daily [--write] [--check] [--allow-degraded]``: the nightly job (``daily.run``): a dry run
  prints the plan and the verdict on what is stored; ``--write`` fetches, publishes the market
  tables, writes ``daily-<run_id>-report.json`` / ``.md`` and sends the ntfy alert, under the job
  lock ``<reports>/.daily.lock``; ``--check`` is the deploy preflight. Configuration from the
  environment (``daily.config``).
- ``repair (draft --orders JSON --out CSV | apply --file CSV --sha256 HASH | verify ...)``: change
  wrong stored prices or actions, once, from a private hashed file (``repair.command``).
- ``report [--index CODE [--as-of T] [--precedence ...] [--snapshot-precedence ...]
  [--staleness-days N] [--max-missing-share X]
  [--min-delisting-gap-sessions N]]``: the newest pieces merged into ``<run_id>-report.json`` /
  ``.md``, with the store's coverage of the index (defaults: the store recipes'); without
  ``--index`` the report is degraded (``coverage_not_run``).

Declarations: every ``--write`` landing carries the declarations of its rows' source codes that
differ from the store's published ones (``pipeline``'s module docstring). Those are read from the
store when it is configured (``OPEN_DATA_STORE_DATA_ROOT`` and ``OPEN_DATA_STORE_CATALOG``); else,
and in a dry run, none is (every declaration lands; a dry run lists them all), except for
``declare``, whose dry run reads the store when configured and says which declarations would land
and which are already published. ``map`` also reads
them when it reads the published identifiers, and takes the newest history load's declaration
from its run directory (its rows may not be published yet).

A usage error (arguments, missing paths, an adapter not allowed, an unregistered source code)
is refused before any work: exit 1, a message on stderr, no run record and no report
(argparse's own errors, an unknown option or a missing argument, still exit 2).
Otherwise each command prints one summary line (counts, never a label) and exits 0 (``ok``), 3
(``degraded``; 0 with ``--allow-degraded``) or 1 (``error``). An exception is caught: its type and
message go to stderr, and an ``error`` report naming its type only is written to the reports
directory (dry run included) before the exit. A successful ``--write`` whose run record cannot
be saved exits 1 ("batches landed but run record not saved", "archive written ..." for a
fetch).
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from open_data_store.contracts.base import Contract
from open_data_store.contracts.standard.market import (
    CATALOG_MEMBERS,
    INDEX_CALENDAR,
    INDEX_CHANGES,
    INDEX_SNAPSHOTS,
    INSTRUMENT_IDENTIFIERS,
    INSTRUMENT_PROFILES,
    PRICES,
)
from open_data_store.market.coverage import (
    DEFAULT_MAX_MISSING_SHARE,
    DEFAULT_MIN_DELISTING_GAP_SESSIONS,
)
from open_data_store.market.membership import DEFAULT_STALENESS_DAYS
from open_data_store.sources import SourceInfo

from market_data import pipeline
from market_data.adapters.base import Adapter, allowed_adapters, load_adapters
from market_data.archive import ARCHIVE_ENV, RawArchive
from market_data.compositions.pages import (
    INDEX_PAGES,
    IndexPages,
    PageArchive,
    WikipediaClient,
    user_agent_from_env,
)
from market_data.compositions.timeline import Correction, load_corrections
from market_data.etf_catalog import CATALOG_CODE, load_catalog
from market_data.index_calendar import DEFAULT_HORIZON_YEARS
from market_data.index_changes import PUBLIC_CHANGES_COLUMNS
from market_data.repair import command as _repair
from market_data.reports import REPORTS_ENV, write_report
from market_data.resolve.mapping import load_manual_mapping

__all__ = ["EXIT_DEGRADED", "EXIT_ERROR", "EXIT_OK", "main", "make_adapter"]

EXIT_OK, EXIT_DEGRADED, EXIT_ERROR = 0, 3, 1  # as open-data-store's publisher
COMPARE_SINCE = date(2015, 1, 1)  # ``compositions --compare``: the corrections begin there
_LISTED = 20  # planned requests printed by a fetch dry run
PROVIDER_SOURCES = ("massive", "tiingo")


class UsageError(ValueError):
    """A command refused before any work (arguments, paths, allowed adapters): exit 1, no run
    record and no report."""


def make_adapter(source: str) -> Adapter:
    """The installed adapter of ``source``, which ``MOF_MARKET_ADAPTERS`` must allow."""
    if source not in allowed_adapters():
        raise UsageError(f"adapter {source!r} is not allowed: add it to MOF_MARKET_ADAPTERS")
    return load_adapters([source])[source]


def make_wikipedia(archive: PageArchive) -> WikipediaClient:
    """The Wikipedia client, under the operator's own User-Agent."""
    return WikipediaClient(user_agent_from_env(), archive=archive)


def _close(adapter: Adapter) -> None:
    close = getattr(adapter, "close", None)
    if callable(close):
        close()


def _path(flag: Path | None, env: str) -> Path | None:
    if flag is not None:
        return flag
    raw = os.environ.get(env, "").strip()
    return Path(raw) if raw else None


def _require(path: Path | None, what: str, env: str) -> Path:
    if path is None:
        raise UsageError(f"no {what}: pass --{what.split()[0]} or set {env}")
    return path


def _reports(args: argparse.Namespace) -> Path | None:
    return _path(args.reports, REPORTS_ENV)


def _archive(args: argparse.Namespace) -> RawArchive:
    return RawArchive(_require(_path(args.archive, ARCHIVE_ENV), "archive", ARCHIVE_ENV))


def _write_needs(args: argparse.Namespace) -> tuple[Path, Path]:
    """(landing, reports) for a ``--write``."""
    reports = _require(_reports(args), "reports directory", REPORTS_ENV)
    try:
        return pipeline.landing_root(getattr(args, "landing", None)), reports
    except ValueError as exc:
        raise UsageError(str(exc)) from None


def _store_latest(contract: Contract) -> pa.Table:
    """The published rows of ``contract``, latest per natural key (none published: empty)."""
    from open_data_store.config import StoreConfig
    from open_data_store.reader import Store
    from open_data_store.reader.api import UnknownDataset

    name = contract.table_name
    with Store.open(StoreConfig.from_env()) as store:
        try:
            published = store.is_published(name)
        except UnknownDataset:
            published = False
        if not published:
            return contract.schema.empty_table()
        table = store.read_asof(name, datetime.now(UTC))
    from market_data.daily._steps import conform_to_contract

    table = table.drop_columns([c for c in ("entity_id", "batch_id") if c in table.column_names])
    return conform_to_contract(table, contract)


def _store_identifiers() -> pa.Table:
    """The published identifiers (every source: the mapper runs on the store host)."""
    return _store_latest(INSTRUMENT_IDENTIFIERS)


def _waiting(landing: Path, contract: Contract) -> bool:
    """A batch of ``contract`` waits in the landing (the publisher's rule: a ``.tmp-`` directory is
    an unfinished batch, never published)."""
    batches = landing / contract.table_name
    return batches.is_dir() and any(
        p.is_dir() and not p.name.startswith(".tmp-") for p in batches.iterdir()
    )


def _store_configured() -> bool:
    from open_data_store.config import ENV_CATALOG, ENV_DATA_ROOT

    return bool(os.environ.get(ENV_DATA_ROOT) and os.environ.get(ENV_CATALOG))


def _published_sources() -> dict[str, SourceInfo]:
    """The store's published declarations (``published_sources``); empty when no store is
    configured (every declaration then lands)."""
    from open_data_store.config import StoreConfig
    from open_data_store.reader import Store
    from open_data_store.sources import published_sources

    if not _store_configured():
        return {}
    with Store.open(StoreConfig.from_env()) as store:
        return published_sources(store)


def _identifiers(path: Path | None) -> pa.Table:
    if path is not None:
        schema = INSTRUMENT_IDENTIFIERS.schema
        return pq.read_table(path).select(schema.names).cast(schema)
    return _store_identifiers()


# --- commands -----------------------------------------------------------------------------------

Body = Callable[[argparse.Namespace, str, datetime], pipeline.StepResult]


def _load_history(args: argparse.Namespace, run_id: str, started: datetime) -> pipeline.StepResult:
    landing = reports = None
    if args.write:
        landing, reports = _write_needs(args)
    # a snapshot already published is restated at the load time, never backdated: the store's
    # rows whenever it is configured (a dry run says what a write does), unless a file is given
    if args.previous_snapshots:
        previous = pq.read_table(args.previous_snapshots)
    else:
        previous = _store_latest(INDEX_SNAPSHOTS) if _store_configured() else None
    options = {}
    if args.max_non_session_share is not None:
        options["max_non_session_share"] = args.max_non_session_share
    return pipeline.load_history(
        args.dir,
        run_id=run_id,
        started_at=started,
        write=args.write,
        landing=landing,
        reports=reports,
        previous_snapshots=previous,
        published=_published_sources() if args.write else None,
        **options,
    )


def _declare(args: argparse.Namespace, run_id: str, started: datetime) -> pipeline.StepResult:
    from market_data.adapters.file import read_declaration

    landing = None
    if args.write:
        landing, _ = _write_needs(args)
    if args.from_manifest is not None:
        infos = [read_declaration(args.from_manifest)]
    else:
        installed = pipeline.declarations()
        unknown = sorted(set(args.installed) - set(installed))
        if unknown:  # source codes, not labels: safe to name
            raise UsageError(
                f"--installed names code(s) {unknown} nobody installed declares "
                f"(installed: {sorted(installed)})"
            )
        infos = [installed[c] for c in dict.fromkeys(args.installed)]
    # the store's declarations whenever it is configured (a dry run then says what lands)
    published = _published_sources()
    if not args.write:
        changed = {i.code for i in pipeline.changed_declarations(infos, published)}
        for i in infos:
            if i.code in changed:
                print(f"  would declare {i.code} (origin {i.origin}): {i.licence}")
            else:
                print(f"  already published {i.code} (origin {i.origin}): unchanged")
    return pipeline.declare(
        infos,
        run_id=run_id,
        started_at=started,
        write=args.write,
        landing=landing,
        published=published,
    )


def _range(args: argparse.Namespace) -> tuple[date | None, date | None]:
    if args.date is not None:
        if args.date_from is not None or args.date_to is not None:
            raise UsageError("pass --date or --from/--to, not both")
        return args.date, args.date
    if (args.date_from is None) != (args.date_to is None):
        raise UsageError("pass both --from and --to (or --date)")
    return args.date_from, args.date_to


def _plan(args: argparse.Namespace) -> pipeline.FetchPlan:
    """The fetch plan; an argument the adapter would refuse is a usage error."""
    start, end = _range(args)
    try:
        return pipeline.plan_fetch(args.source, args.kind, args.symbols, start, end)
    except ValueError as exc:
        raise UsageError(str(exc)) from None


def _fetch_plan(args: argparse.Namespace) -> int:
    plan = _plan(args)
    for r in plan.requests[:_LISTED]:
        span = "" if r.requested_from is None else f" {r.requested_from}..{r.requested_to}"
        print(f"  would request {r.kind} {r.source_symbol}{span}")
    if len(plan.requests) > _LISTED:
        print(f"  ... and {len(plan.requests) - _LISTED} more")
    print(f"fetch: plan (dry run) source={plan.source} requests={len(plan.requests)}; {plan.quota}")
    return EXIT_OK


def _fetch(args: argparse.Namespace, run_id: str, started: datetime) -> pipeline.StepResult:
    _require(_reports(args), "reports directory", REPORTS_ENV)
    _plan(args)  # refuse bad arguments before any request or record
    start, end = _range(args)
    archive = _archive(args)
    adapter = make_adapter(args.source)

    def progress(i: int, result) -> None:
        print(f"  [{i}] {result.kind} {result.status}", file=sys.stderr, flush=True)

    try:
        return pipeline.fetch(
            adapter,
            args.kind,
            args.symbols,
            start,
            end,
            archive=archive,
            run_id=run_id,
            started_at=started,
            progress=progress,
        )
    finally:
        _close(adapter)


def _map(args: argparse.Namespace, run_id: str, started: datetime) -> pipeline.StepResult:
    if args.allow_remint and not args.no_existing:
        raise UsageError("--allow-remint only applies with --no-existing")
    if args.no_existing and not args.allow_remint and _store_configured():
        if _store_identifiers().num_rows:
            raise UsageError(
                "--no-existing on a store that already holds identifiers would mint a new id "
                "for every instrument: drop --no-existing to map against the store, or pass "
                "--allow-remint to re-mint on purpose"
            )
    landing = None
    reports = _reports(args)
    if args.write:
        landing, reports = _write_needs(args)
        if _waiting(landing, INSTRUMENT_IDENTIFIERS):
            raise UsageError(
                "an instrument_identifiers batch is waiting in the landing: publish it first; "
                "this map would not see its new ids and would mint others for the same companies"
            )
    from_store = args.existing is None and not args.no_existing
    if args.existing is not None:
        existing = _identifiers(args.existing)
    elif args.no_existing:
        existing = None
    else:
        existing = _store_identifiers()
    # the store's declarations whenever the store is read (a dry run then says what a write does)
    published = _published_sources() if args.write or from_store else {}
    observations = [pq.read_table(p) for p in args.observations or []]
    spans = [pq.read_table(p) for p in args.spans or []]
    if not args.observations and reports is not None:
        found = pipeline.saved_artifacts(reports, "load-history", pipeline.OBSERVATIONS_FILE)
        observations += [pq.read_table(p) for p in found]
    if not args.spans and reports is not None:
        found = pipeline.saved_artifacts(reports, "load-history", pipeline.SPANS_FILE)
        spans += [pq.read_table(p) for p in found]
    extra = []
    if reports is not None:  # the newest history load's declaration: maybe not published yet
        found = pipeline.saved_artifacts(reports, "load-history", pipeline.DECLARATION_FILE)
        extra = pipeline.saved_declarations(found)
    archive_path = _path(args.archive, ARCHIVE_ENV)
    if archive_path is not None:
        archive = RawArchive(archive_path)
        sources = [s for s in allowed_adapters() if s in PROVIDER_SOURCES]
        for code, adapter in load_adapters(sources).items():
            try:
                found_obs = pipeline.archive_observations(archive, adapter)
                if found_obs is not None:
                    observations.append(found_obs)
                if archive.symbols(code, "prices"):
                    spans.append(pipeline.archive_spans(archive, adapter))
            finally:
                _close(adapter)
    client = None
    if args.openfigi or args.listings:
        from market_data.resolve.openfigi import OpenFigiClient

        client = OpenFigiClient.from_env()
        if not client.keyed:
            from market_data.resolve.openfigi import KEY_HELP

            print(f"map: {KEY_HELP}", file=sys.stderr)
    try:
        return pipeline.map_identifiers(
            observations=observations,
            spans=spans,
            existing=existing,
            manual=load_manual_mapping(),
            figi_client=client if args.openfigi else None,
            listings_client=client if args.listings else None,
            run_id=run_id,
            started_at=started,
            write=args.write,
            landing=landing,
            reports=reports,
            published=published,
            extra=extra,
        )
    finally:
        if client is not None:
            client.close()


def _build(args: argparse.Namespace, run_id: str, started: datetime) -> pipeline.StepResult:
    if (args.date_from is None) != (args.date_to is None):
        raise UsageError("pass both --from and --to (or neither)")
    window = None if args.date_from is None else (args.date_from, args.date_to)
    landing = None
    if args.write:
        landing, _ = _write_needs(args)
    archive = _archive(args)
    symbols: list[str] | None = None
    if not args.all_symbols:
        symbols = pipeline.mapped_symbols(_identifiers(args.identifiers), args.source)
        if not symbols:
            raise ValueError(
                f"no mapped symbol of {args.source!r} in the identifiers: run `map` first, or "
                "pass --all-symbols to build every archived symbol"
            )
    adapter = make_adapter(args.source)
    try:
        return pipeline.build(
            adapter,
            archive=archive,
            symbols=symbols,
            run_id=run_id,
            started_at=started,
            write=args.write,
            landing=landing,
            published=_published_sources() if args.write else None,
            sessions=window,
        )
    finally:
        _close(adapter)


def _index_reference(
    args: argparse.Namespace, run_id: str, started: datetime
) -> pipeline.StepResult:
    from market_data.tokens import salt_from_env

    if not args.export.is_dir():
        raise UsageError("--export is not a directory")
    missing = [p for p in args.public_changes if not p.is_file()]
    if missing:  # the operator's own paths
        raise UsageError(f"--public-changes: no such file(s) {[str(p) for p in missing]}")
    if args.horizon_years < 0:
        raise UsageError("--horizon-years must be >= 0")
    landing = reports = None
    if args.write:
        landing, reports = _write_needs(args)
    # the store's rows and declarations whenever it is configured (a dry run says what a write
    # does); none configured: no previous calendar, nothing retired
    stored = _store_configured()
    return pipeline.index_reference(
        args.export,
        args.public_changes,
        run_id=run_id,
        started_at=started,
        write=args.write,
        landing=landing,
        reports=reports,
        salt=salt_from_env(),
        horizon_years=args.horizon_years,
        previous_calendar=_store_latest(INDEX_CALENDAR) if stored else None,
        previous_changes=_store_latest(INDEX_CHANGES) if stored else None,
        published=_published_sources(),
    )


def _compositions(args: argparse.Namespace, run_id: str, started: datetime) -> pipeline.StepResult:
    from open_data_store.config import StoreConfig

    from market_data.adapters.massive import MassiveAdapter
    from market_data.daily.compositions import unapproved
    from market_data.daily.config import composition_settings

    try:
        settings = composition_settings()
        corrections = load_corrections(settings.pop("corrections"))
    except OSError as exc:
        raise UsageError(f"MOF_COMPOSITIONS_CORRECTIONS: not read ({type(exc).__name__})") from None
    except ValueError as exc:  # a setting (``ConfigError``), or the rows of the corrections file
        raise UsageError(str(exc)) from None
    if args.since is not None:
        settings["since"] = args.since
    elif args.compare:  # a first date set next to an export would leave nothing to compare
        settings["since"] = min(settings["since"], COMPARE_SINCE)
    rules = [INDEX_PAGES[code] for code in dict.fromkeys(args.index)]
    archive = PageArchive(_archive(args).root)
    if args.compare:
        return _compare(args, run_id, rules, archive, corrections, settings)
    landing = reports = client = None
    if args.write:
        landing, reports = _write_needs(args)
        if not _store_configured():
            raise UsageError("--write needs the store: what it holds already must not land twice")
        if missing := unapproved(StoreConfig.from_env()):
            raise UsageError(
                f"the store has not approved {', '.join(missing)}: approve them with its own "
                "tooling first, it would refuse the rows"
            )
        for contract in (INDEX_SNAPSHOTS, INDEX_CHANGES, INSTRUMENT_IDENTIFIERS):
            if _waiting(landing, contract):
                raise UsageError(
                    f"a batch of {contract.name} is waiting in the landing: publish it first, its "
                    "rows would be worked out a second time"
                )
        if not args.from_archive:
            try:
                client = make_wikipedia(archive)
            except ValueError as exc:
                raise UsageError(str(exc)) from None
    try:
        stored = _store_configured()
        result, report = pipeline.compositions(
            rules,
            client=client,
            archive=archive,
            snapshots=_rows(INDEX_SNAPSHOTS, stored),
            changes=_rows(INDEX_CHANGES, stored),
            identifiers=_rows(INSTRUMENT_IDENTIFIERS, stored),
            published=_published_sources(),
            corrections=corrections,
            daily_code=MassiveAdapter.source_code,
            now=lambda: datetime.now(UTC),
            run_id=run_id,
            write=args.write,
            landing=landing,
            reports=reports,
            rebuild=args.rebuild,
            **settings,
        )
    finally:
        if client is not None:
            client.close()
    for problem in report.problems:  # page titles and reasons
        print(f"compositions: {problem}", file=sys.stderr)
    since = settings["since"]
    for code, first in report.short.items():
        print(
            f"compositions: {code}: the history in the store begins on {first}, after {since} (a "
            "first build cut short, or an earlier first date asked since): compositions --rebuild "
            f"--write --since {since} completes it",
            file=sys.stderr,
        )
    return result


def _compare(
    args: argparse.Namespace,
    run_id: str,
    rules: list[IndexPages],
    archive: PageArchive,
    corrections: tuple[Correction, ...],
    settings: dict[str, Any],
) -> pipeline.StepResult:
    """The compositions of the file sources against Wikipedia's: counts by index and year printed,
    names in the run directory with ``--write``."""
    from market_data.adapters.massive import MassiveAdapter

    if args.rebuild:
        raise UsageError("--compare lands nothing: --rebuild has no use with it")
    if not _store_configured():
        raise UsageError("--compare needs the store: it holds the compositions to compare")
    reports = _require(_reports(args), "reports directory", REPORTS_ENV) if args.write else None
    result = pipeline.compare_compositions(
        rules,
        archive=archive,
        snapshots=_store_latest(INDEX_SNAPSHOTS),
        changes=_store_latest(INDEX_CHANGES),
        identifiers=_store_identifiers(),
        published=_published_sources(),
        corrections=corrections,
        daily_code=MassiveAdapter.source_code,
        since=settings["since"],
        lag_sessions=settings["lag_sessions"],
        now=lambda: datetime.now(UTC),
        run_id=run_id,
        write=args.write,
        reports=reports,
    )
    for code, years in result.by_year.items():
        for year, n in years.items():
            print(
                f"  {code} {year}: {n['compared']} compared, differing members: median "
                f"{n['median']}, most {n['most']}"
                + (f"; {n['by_ticker']} at most paired by ticker" if n["by_ticker"] else "")
                + (
                    f"; {n['unnamed']} at most without instrument in the file"
                    if n["unnamed"]
                    else ""
                )
                + (f"; {n['not_compared']} not compared" if n["not_compared"] else "")
            )
    return result


def _rows(contract: Contract, stored: bool) -> pa.Table:
    return _store_latest(contract) if stored else contract.schema.empty_table()


def _compositions_plan(args: argparse.Namespace) -> bool:
    """The pages a write would ask, printed; False when none is archived: a dry run has nothing
    to compute on."""
    archive, archived = PageArchive(_archive(args).root), False
    for rule in (INDEX_PAGES[code] for code in dict.fromkeys(args.index)):
        for title in (rule.members_title, rule.changes_title):
            pages = archive.read(title, newest_first=True, damaged=lambda reason: None)
            newest = next(pages, None)
            have = "none"
            if newest is not None:
                archived = True
                have = f"revision {newest.revision}, read {newest.fetched_at:%Y-%m-%d %H:%M} UTC"
            print(f"  would ask {title!r} (archived: {have})")
    return archived


def _coverage(args: argparse.Namespace):
    """The store's coverage of ``--index`` (None without ``--index``: ``coverage_not_run``)."""
    if args.index is None:
        return None
    from open_data_store.config import StoreConfig
    from open_data_store.reader import Store

    as_of = args.as_of or datetime.now(UTC)
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise UsageError("--as-of must carry a UTC offset, e.g. 2026-11-20T21:00:00+00:00")
    with Store.open(StoreConfig.from_env()) as store:
        return pipeline.store_coverage(
            store,
            index_code=args.index,
            as_of=as_of,
            precedence=args.precedence,
            snapshot_precedence=args.snapshot_precedence,
            staleness_days=args.staleness_days,
            max_missing_share=args.max_missing_share,
            min_delisting_gap_sessions=args.min_delisting_gap_sessions,
        )


def _report(args: argparse.Namespace, run_id: str, started: datetime) -> pipeline.StepResult:
    reports = _require(_reports(args), "reports directory", REPORTS_ENV)
    return pipeline.report(
        reports,
        run_id=run_id,
        started_at=started,
        write=args.write,
        coverage_result=_coverage(args),
    )


_QUARTER = re.compile(r"\d{4}q[1-4]")
NCEN_QUARTERS = 5  # N-CEN is annual per fund: five quarterly data sets cover every fund's latest


def _profile_inputs(entries, args: argparse.Namespace) -> pipeline.ProfileInputs:
    """SEC facts (archived under the raw archive's ``sec/``) and OpenFIGI security types."""
    from market_data.resolve.openfigi import OpenFigiClient, us_ticker_job
    from market_data.resolve.sec_funds import SecArchive, SecClient, user_agent_from_env

    sec = SecClient(user_agent_from_env(), archive=SecArchive(_archive(args).root))
    figi = OpenFigiClient.from_env()

    def figi_types(items):
        results = figi.map([us_ticker_job(e.ticker) for e in items])
        out: dict[str, str] = {}
        for e, result in zip(items, results, strict=True):
            for d in result.get("data") or ():
                if d.get("compositeFIGI") == e.composite_figi and d.get("securityType"):
                    out[e.composite_figi] = d["securityType"]
        return out

    try:
        return pipeline.gather_profile_inputs(
            entries,
            sec,
            figi_types,
            ncen_quarters=args.ncen_quarters,
            series_year=args.series_year,
        )
    finally:
        sec.close()


def _catalog_first_sessions(identifiers: pa.Table) -> dict:
    """First priced session per mapped instrument, from the store's prices of the mapped
    source series only (empty when no store is configured)."""
    if not _store_configured() or not identifiers.num_rows:
        return {}
    from open_data_store.config import StoreConfig
    from open_data_store.reader import Store

    rows = identifiers.filter(pc.equal(identifiers["id_scheme"], "source_symbol"))
    symbols = sorted({v.split(":", 1)[1] for v in rows["id_value"].to_pylist() if ":" in v})
    if not symbols:
        return {}
    with Store.open(StoreConfig.from_env()) as store:
        if not store.is_published(PRICES.table_name):
            return {}
        prices = store.read_asof(
            PRICES.table_name, datetime.now(UTC), filters={"source_symbol": symbols}
        )
    from market_data.daily._steps import conform_to_contract

    prices = prices.drop_columns([c for c in ("entity_id", "batch_id") if c in prices.column_names])
    return pipeline.catalog_first_sessions(conform_to_contract(prices, PRICES), identifiers)


def _profiles(args: argparse.Namespace, run_id: str, started: datetime) -> pipeline.StepResult:
    if not args.ncen_quarters or not all(_QUARTER.fullmatch(q) for q in args.ncen_quarters):
        raise UsageError("--ncen-quarters must look like 2026q2 (one or more)")
    if not 2000 <= args.series_year <= 2100:
        raise UsageError("--series-year must be a four-digit year")
    entries = load_catalog(args.catalog)
    identifiers = _identifiers(args.identifiers)
    landing = reports = None
    if args.write:
        landing, reports = _write_needs(args)
    else:
        reports = _reports(args)
    stored = _store_configured()
    previous = (
        {c.name: _store_latest(c) for c in (INSTRUMENT_PROFILES, CATALOG_MEMBERS)}
        if stored
        else None
    )
    return pipeline.profiles(
        entries,
        run_id=run_id,
        started_at=started,
        write=args.write,
        landing=landing,
        reports=reports,
        inputs=_profile_inputs(entries, args),
        identifiers=identifiers,
        first_sessions=_catalog_first_sessions(identifiers),
        published=_published_sources(),
        previous=previous,
        catalog_code=args.catalog,
    )


_BODIES: dict[str, Body] = {
    "load-history": _load_history,
    "declare": _declare,
    "fetch": _fetch,
    "map": _map,
    "build": _build,
    "index-reference": _index_reference,
    "compositions": _compositions,
    "profiles": _profiles,
    "report": _report,
}


# --- running ------------------------------------------------------------------------------------


def _exit_code(result: pipeline.StepResult, allow_degraded: bool) -> int:
    if result.outcome == "error":
        return EXIT_ERROR
    if result.outcome == "degraded" and not allow_degraded:
        return EXIT_DEGRADED
    return EXIT_OK


def _record(step: str, args: argparse.Namespace, result: pipeline.StepResult) -> bool:
    """Keep the step's piece (``--write``) and, for an ``error`` outcome, write its report
    (type name only) to the reports directory, dry run included. Returns False when the run
    record of a successful ``--write`` could not be kept (its batches did land): the caller
    exits with the error code."""
    reports = _reports(args)
    error = result.outcome == "error"
    if reports is None:
        if error:
            print(f"{step}: no error report written ({REPORTS_ENV} not set)", file=sys.stderr)
        return True
    report_written = False
    if error:
        try:
            write_report(result.summary, reports)
            report_written = True
        except Exception as exc:  # noqa: BLE001 - an error run exits 1 whatever happens here
            print(f"{step}: error report not written ({type(exc).__name__})", file=sys.stderr)
    if not (args.write and step != "report"):
        return True
    try:
        pipeline.save_piece(reports, result)
    except Exception as exc:  # noqa: BLE001 - said on stderr, and the exit code says it too
        name = type(exc).__name__
        if error:
            said = "error report written" if report_written else "no error report"
            print(f"{step}: {said}, but run record not saved: {name}", file=sys.stderr)
            return True
        done = "archive written" if step == "fetch" else "batches landed"
        print(f"{step}: {done} but run record not saved: {name}", file=sys.stderr)
        return False
    return True


def _step_source(step: str, args: argparse.Namespace) -> str | None:
    """The source a step's pieces are keyed by, the same whether it fails or succeeds: a history
    load's is its manifest's ``source_code`` (None when the manifest cannot be read)."""
    if step == "load-history":
        from market_data.adapters.file import HistoryFileError, read_declaration

        try:
            return read_declaration(args.dir).code
        except HistoryFileError:
            return None
    return getattr(args, "source", None)


def _run(step: str, args: argparse.Namespace) -> int:
    started = datetime.now(UTC)
    run_id = pipeline.new_run_id(step, started)
    try:
        if step == "fetch" and not args.write:
            return _fetch_plan(args)
        if step == "compositions" and not (args.write or args.from_archive or args.compare):
            if not _compositions_plan(args):
                print("compositions: plan (dry run); no page archived yet, nothing to compute on")
                return EXIT_OK
        result = _BODIES[step](args, run_id, started)
    except UsageError as exc:
        print(f"{step}: usage: {exc}", file=sys.stderr)
        return EXIT_ERROR
    except Exception as exc:  # noqa: BLE001 - doctrine: every failure ends in an error report
        print(f"{step}: {type(exc).__name__}: {exc}", file=sys.stderr)
        summary = pipeline.summarize_safely(run_id, started_at=started, error=exc)
        kind = args.kind if step == "fetch" else None
        if step == "compositions" and args.compare:
            kind = "compare"
        result = pipeline.StepResult(step, summary, args.write, _step_source(step, args), kind=kind)
    kept = _record(step, args, result)
    print(result.line())
    if not kept:
        return EXIT_ERROR
    return _exit_code(result, args.allow_degraded)


def _latest_quarters(today: date | None, n: int) -> list[str]:
    """The ``n`` full quarters before ``today``'s quarter, newest first."""
    d = today or datetime.now(UTC).date()
    year, q = d.year, (d.month - 1) // 3  # the quarter before the current one
    out = []
    for _ in range(n):
        if q == 0:
            year, q = year - 1, 4
        out.append(f"{year}q{q}")
        q -= 1
    return out


def _parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--write", action="store_true", help="write (default: a dry run)")
    common.add_argument(
        "--allow-degraded", action="store_true", help="exit 0 on a degraded outcome"
    )
    common.add_argument("--archive", type=Path, help=f"raw archive root (default ${ARCHIVE_ENV})")
    common.add_argument(
        "--reports", type=Path, help=f"private reports dir (default ${REPORTS_ENV})"
    )
    landing = argparse.ArgumentParser(add_help=False)
    landing.add_argument(
        "--landing", type=Path, help="landing root (default $OPEN_DATA_STORE_DATA_ROOT/landing)"
    )

    parser = argparse.ArgumentParser(prog="market-data", description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("load-history", parents=[common, landing], help="load a history file")
    p.add_argument("--dir", type=Path, required=True)
    p.add_argument("--previous-snapshots", type=Path)
    p.add_argument("--max-non-session-share", type=float)

    p = sub.add_parser(
        "declare", parents=[common, landing], help="land only source declarations (no rows)"
    )
    door = p.add_mutually_exclusive_group(required=True)
    door.add_argument("--from-manifest", type=Path, metavar="DIR", help="a history export")
    door.add_argument("--installed", nargs="+", metavar="CODE", help="installed declarations")

    p = sub.add_parser("fetch", parents=[common], help="fetch into the raw archive")
    p.add_argument("--source", required=True, choices=PROVIDER_SOURCES)
    p.add_argument("--kind", default="prices", choices=("prices", "actions", "symbols"))
    p.add_argument("--date", type=date.fromisoformat)
    p.add_argument("--from", dest="date_from", type=date.fromisoformat)
    p.add_argument("--to", dest="date_to", type=date.fromisoformat)
    p.add_argument("--symbols", nargs="*", default=[])

    p = sub.add_parser("map", parents=[common, landing], help="map symbols to instruments")
    p.add_argument("--observations", type=Path, nargs="*")
    p.add_argument("--spans", type=Path, nargs="*")
    group = p.add_mutually_exclusive_group()
    group.add_argument("--existing", type=Path)
    group.add_argument("--no-existing", action="store_true")
    p.add_argument(
        "--allow-remint",
        action="store_true",
        help="DANGEROUS: with --no-existing, map even when the store already holds "
        "identifiers (every instrument gets a new id)",
    )
    p.add_argument("--openfigi", action="store_true")
    p.add_argument(
        "--listings",
        action="store_true",
        help="exchange-qualified tickers from OpenFIGI (one job per new instrument)",
    )

    p = sub.add_parser("build", parents=[common, landing], help="build batches from the archive")
    p.add_argument("--source", required=True, choices=PROVIDER_SOURCES)
    p.add_argument("--identifiers", type=Path)
    p.add_argument("--all-symbols", action="store_true")
    p.add_argument("--from", dest="date_from", type=date.fromisoformat, metavar="DATE")
    p.add_argument("--to", dest="date_to", type=date.fromisoformat, metavar="DATE")

    p = sub.add_parser(
        "index-reference",
        parents=[common, landing],
        help="publish the review calendar and the confirmed dated index changes",
    )
    p.add_argument("--export", type=Path, required=True, metavar="DIR", help="a history export")
    p.add_argument(
        "--public-changes",
        type=Path,
        nargs="+",
        required=True,
        metavar="FILE",
        help="public dated changes (CSV: " + ", ".join(PUBLIC_CHANGES_COLUMNS) + ")",
    )
    p.add_argument(
        "--horizon-years",
        type=int,
        default=DEFAULT_HORIZON_YEARS,
        help=f"calendar years projected past today (default {DEFAULT_HORIZON_YEARS})",
    )

    p = sub.add_parser(
        "compositions",
        parents=[common, landing],
        help="the members of the S&P 500 and the Nasdaq-100, dated, from Wikipedia",
    )
    p.add_argument(
        "--index",
        nargs="+",
        choices=sorted(INDEX_PAGES),
        default=list(INDEX_PAGES),
        help=f"index codes (default: {' '.join(INDEX_PAGES)})",
    )
    p.add_argument(
        "--since",
        type=date.fromisoformat,
        metavar="DATE",
        help="first date of the first build (default $MOF_COMPOSITIONS_SINCE, else 2015-01-01)",
    )
    p.add_argument(
        "--from-archive", action="store_true", help="use the archived pages, ask Wikipedia nothing"
    )
    p.add_argument(
        "--rebuild",
        action="store_true",
        help="walk back from today's list again, from --since; what differs is restated today",
    )
    p.add_argument(
        "--compare",
        action="store_true",
        help="compare every composition of your file sources since --since (default 2015-01-01 at "
        "the latest) with Wikipedia's of the same date; asks nothing, lands nothing",
    )

    p = sub.add_parser(
        "profiles",
        parents=[common, landing],
        help="publish the ETF catalogue's profiles, confirmed by SEC and OpenFIGI",
    )
    p.add_argument(
        "--catalog", default=CATALOG_CODE, help=f"catalogue code (default {CATALOG_CODE})"
    )
    p.add_argument(
        "--ncen-quarters",
        nargs="+",
        default=_latest_quarters(None, NCEN_QUARTERS),
        metavar="YYYYqN",
        help=f"N-CEN data set quarters (default: the last {NCEN_QUARTERS} full quarters; "
        "N-CEN is annual per fund)",
    )
    p.add_argument(
        "--series-year",
        type=int,
        default=datetime.now(UTC).year,
        metavar="YEAR",
        help="series/class file year (default: this year)",
    )
    p.add_argument("--identifiers", type=Path, help="identifiers Parquet (default: the store)")

    p = sub.add_parser("report", parents=[common], help="merge the newest pieces into a report")
    p.add_argument("--index", help="index code whose store coverage the report runs")
    p.add_argument("--as-of", type=datetime.fromisoformat, help="coverage as known then")
    p.add_argument("--precedence", nargs="*", default=[], help="price source precedence")
    p.add_argument(
        "--snapshot-precedence",
        nargs="*",
        default=[],
        help="index-snapshot source precedence for membership (separate from prices')",
    )
    p.add_argument("--staleness-days", type=int, default=DEFAULT_STALENESS_DAYS)
    p.add_argument("--max-missing-share", type=float, default=DEFAULT_MAX_MISSING_SHARE)
    p.add_argument(
        "--min-delisting-gap-sessions", type=int, default=DEFAULT_MIN_DELISTING_GAP_SESSIONS
    )
    _repair.add_parser(sub, common, landing)
    p = sub.add_parser("daily", help="the nightly job: prices, verdict, report and alert")
    p.add_argument("--write", action="store_true", help="fetch and publish (default: a dry run)")
    p.add_argument("--check", action="store_true", help="the deploy preflight only")
    p.add_argument("--allow-degraded", action="store_true", help="exit 0 on a degraded outcome")
    return parser


DAILY_LOCK = ".daily.lock"  # the job lock, in the reports directory


def _daily(args: argparse.Namespace) -> int:
    """``daily``: the nightly job (``daily.run``). Its configuration and paths come from the
    environment only; a bad value is a usage error (names, never values). ``--write`` holds the
    job lock ``<reports>/.daily.lock`` (non-blocking: a second run exits 1 at once, and the
    active run alerts for itself). Under ``--write``, a failure before the run (configuration,
    deps, the job lock unavailable) sends a best-effort urgent ntfy naming the error type only
    (``NTFY_URL`` read from the environment when the configuration itself failed)."""
    import fcntl

    from market_data.daily import run as daily
    from market_data.daily.config import DailyConfig

    config = None
    try:
        config = DailyConfig.from_env()
        deps = daily.DailyDeps.from_env()
    except Exception as exc:  # noqa: BLE001 - ConfigError, a path or the store unset, ...
        plain = isinstance(exc, (ValueError, RuntimeError))  # messages name variables only
        print(f"daily: usage: {exc if plain else type(exc).__name__}", file=sys.stderr)
        if args.write and not args.check:
            url = config.ntfy_url if config is not None else os.environ.get("NTFY_URL")
            daily.alert_error(url, type(exc).__name__)
        return EXIT_ERROR
    if args.check:
        notes: list[str] = []
        problems = daily.check(config, deps, notes=notes)
        for problem in problems:
            print(f"  {problem}")
        for note in notes:  # information only, never a failure
            print(f"  note: {note}")
        print("daily --check: " + (f"{len(problems)} problem(s)" if problems else "ok"))
        return EXIT_ERROR if problems else EXIT_OK
    lock = None
    if args.write:
        try:
            deps.reports.mkdir(parents=True, exist_ok=True)
            lock = open(deps.reports / DAILY_LOCK, "w")  # noqa: SIM115 - held for the run
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("daily: another daily run is active", file=sys.stderr)
            lock.close()  # type: ignore[union-attr]
            return EXIT_ERROR
        except OSError as exc:
            print(f"daily: job lock unavailable ({type(exc).__name__})", file=sys.stderr)
            if lock is not None:
                lock.close()
            daily.alert_error(config.ntfy_url, type(exc).__name__, client=deps.http)
            return EXIT_ERROR
    try:
        result = daily.run_daily(config, deps, write=args.write)
    finally:
        if lock is not None:
            lock.close()
    print(result.line)
    if result.exit_code == EXIT_DEGRADED and args.allow_degraded:
        return EXIT_OK  # a degraded run only: a report write failure stays an error
    return result.exit_code


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command == "daily":
        return _daily(args)
    if args.command == "repair":
        return _repair.run(args)
    return _run(args.command, args)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
