"""The night's first step when ``MOF_DAILY_COMPOSITIONS`` is ``wikipedia``: the index members.

It runs before the night takes its clock, with its own publish: what it lands is known at its own
clock, so the night judges the members of the day, prices to fetch or not. It reads the store
itself (compositions and identifiers, no price), refuses the preconditions the night refuses, and
publishes what an interrupted run left before it works anything out. After the night's map has
published, the links are worked out again: a member mapped tonight counts tonight.

The step never stops the night. A page refused, late or wrong is a note, and the last good
composition stays; a conflict that lasts degrades it. Any failure nobody expected, here or when the
links are worked out again, is caught by the run (``daily.run``): the night goes on with what is
published, and is degraded (``composition_error``). Only a setting that makes no sense, a store
that could not take the rows and a publication that fails end the run, as in every other step.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.compute as pc
from open_data_store.config import StoreConfig
from open_data_store.contracts.standard.market import (
    CORPORATE_ACTIONS,
    INDEX_CHANGES,
    INDEX_SNAPSHOTS,
    INSTRUMENT_IDENTIFIERS,
    PRICES,
)
from open_data_store.market.membership import DEFAULT_STALENESS_DAYS, membership_intervals
from open_data_store.reader import Store
from open_data_store.sources import published_sources

from market_data import pipeline
from market_data.compositions.pages import SOURCE, IndexPages, PageArchive
from market_data.compositions.step import BLOCKED, last_opened
from market_data.compositions.timeline import Correction, load_corrections
from market_data.daily import _steps
from market_data.daily.config import OFF, ConfigError, DailyConfig
from market_data.daily.publish import MARKET_CONTRACTS, MARKET_TABLES, fingerprint_mismatches

if TYPE_CHECKING:
    from market_data.daily.run import DailyDeps

__all__ = ["CONTRACTS", "CompositionStep", "corrections", "differences", "tables", "unapproved"]

CONTRACTS = (INDEX_SNAPSHOTS, INDEX_CHANGES)  # what the step writes besides the night's own tables


def tables(config: DailyConfig) -> tuple[str, ...]:
    """The landing tables a run publishes."""
    more = () if config.compositions == OFF else tuple(c.table_name for c in CONTRACTS)
    return MARKET_TABLES + more


def corrections(config: DailyConfig) -> tuple[Correction, ...]:
    """The reviewed corrections, the operator's file included; ``ConfigError`` when it cannot be
    read (its rows are public facts: the message shows them)."""
    var = "MOF_COMPOSITIONS_CORRECTIONS"
    try:
        return load_corrections(config.compositions_corrections)
    except OSError as exc:
        raise ConfigError(f"{var}: not read ({type(exc).__name__})") from None
    except ValueError as exc:
        raise ConfigError(f"{var}: {exc}") from None


def unapproved(cfg: StoreConfig) -> list[str]:
    """The tables of ``CONTRACTS`` that the catalogue has not approved: they cannot be published."""
    with Store.open(cfg) as store:
        return fingerprint_mismatches(store, CONTRACTS).unapproved


class CompositionStep:
    """The step of one run: refused at once when the settings make no sense."""

    def __init__(self, config: DailyConfig, deps: DailyDeps, run_id: str) -> None:
        self.config, self.deps, self.run_id = config, deps, run_id
        if errors := config.composition_errors():
            raise ConfigError("; ".join(errors))
        if deps.wikipedia is None:
            raise ConfigError("no Wikipedia client")
        self.rules: list[IndexPages] = config.composition_rules()
        self.corrections = corrections(config)
        self.report: pipeline.CompositionReport | None = None

    # --- before the night -------------------------------------------------------------------------

    def run(self, publish: Callable[[], bool]) -> pipeline.StepResult:
        """``publish``: publishes what waits in the landing; False when nothing does."""
        adapter = self.deps.massive()
        try:
            code: str = adapter.source_code
        finally:
            adapter.close()
        view, changes = self._read(code)
        if publish():  # an interrupted run's batches first: their rows would be worked out twice
            view, changes = self._read(code)
        self._check_first_date(view)
        try:
            client = self.deps.wikipedia()
        except ValueError as exc:  # the User-Agent: its message never holds the value
            raise ConfigError(str(exc)) from None
        try:
            result, self.report = pipeline.compositions(
                self.rules,
                client=client,
                archive=PageArchive(self.deps.archive.root),
                snapshots=view.inputs.snapshots,
                changes=changes,
                identifiers=view.identifiers,
                published=view.published,
                corrections=self.corrections,
                daily_code=code,
                since=self.config.compositions_since,
                now=self.deps.now,
                run_id=self.run_id,
                write=True,
                landing=self.deps.store_config.landing,
                reports=self.deps.reports,
                lag_sessions=self.config.compositions_lag_sessions,
                refresh_days=self.config.compositions_refresh_days,
                max_batch_rows=self.config.max_batch_rows,
            )
        finally:
            client.close()
        publish()
        return result

    def _read(self, daily_code: str) -> tuple[_steps.StoreView, pa.Table]:
        """The store without its prices, and Wikipedia's index changes. The preconditions of the
        night are those of the step."""
        now = datetime.now(UTC)
        mine = {"source_code": [SOURCE]}
        with Store.open(self.deps.store_config) as store:
            changes = _steps._read(store, INDEX_CHANGES, now, mine)
            view = _steps.StoreView(
                published=published_sources(store),
                inputs=_steps.Inputs(
                    prices=PRICES.schema.empty_table(),
                    actions=CORPORATE_ACTIONS.schema.empty_table(),
                    snapshots=_steps._read(store, INDEX_SNAPSHOTS, now, mine),
                    identifiers=_steps._read(store, INSTRUMENT_IDENTIFIERS, now, None),
                ),
                fingerprints=fingerprint_mismatches(store, (*MARKET_CONTRACTS, *CONTRACTS)),
                window=(now.date(), now.date()),
            )
        _steps.check_preconditions(view, daily_code)
        return view, changes

    def _check_first_date(self, view: _steps.StoreView) -> None:
        """A first date still to come can start no history."""
        have = set(view.inputs.snapshots["index_code"].to_pylist())
        if have >= {rule.index_code for rule in self.rules}:
            return
        first, opened = self.config.compositions_since, last_opened("XNYS", self.deps.now())
        if first > opened:
            raise ConfigError(
                f"MOF_COMPOSITIONS_SINCE: {first} is after the last session opened, {opened}"
            )

    # --- during the night -------------------------------------------------------------------------

    @property
    def unresolved(self) -> set[str]:
        """The symbols of the current members without an instrument."""
        return set(self.report.unresolved_today) if self.report else set()

    def link_again(self, view: _steps.StoreView) -> str | None:
        """Lands the links that the new mapping changes; the step's line, None when none does."""
        if self.report is None or self.report.link_again is None:
            return None
        links = self.report.link_again(view.identifiers, self.deps.now())
        if not links.rows.num_rows:
            return None
        written = pipeline.land(
            [(INSTRUMENT_IDENTIFIERS, links.rows)],
            landing=self.deps.store_config.landing,
            run_id=self.run_id,
            published=view.published,
        )
        return f"land: ok source={SOURCE} identifiers={sum(written.values())}"

    # --- what the night says ----------------------------------------------------------------------

    @property
    def lasting_conflict(self) -> bool:
        """An index in conflict for more than ``MOF_COMPOSITIONS_CONFLICT_SESSIONS`` sessions."""
        report, limit = self.report, self.config.compositions_conflict_sessions
        return report is not None and any(
            status in BLOCKED and report.conflict_sessions[code] > limit
            for code, status in report.status.items()
        )

    def notes(self) -> set[str]:
        report = self.report
        if report is None:
            return set()
        withdrawn = {
            f"composition_withdrawn_{code}_{len(names)}" for code, names in report.withdrawn.items()
        }
        short = {f"composition_history_cut_short_{code}_see_rebuild" for code in report.short}
        return {*report.reasons, *withdrawn, *short}

    def lines(self) -> list[str]:
        """The notification's: ``SPX +LNG +ROIV -ARE -MOS``. Public tickers; with
        ``MOF_DAILY_NTFY_MAX_NAMES=0`` their number only. Then the pages that cannot be used: a
        page whose layout changed is for the operator to look at, one refused comes back alone."""
        if self.report is None:
            return []
        out = []
        for said, what in ((self.report.changes, ""), (self.report.withdrawn, "withdrawn ")):
            for code, names in said.items():
                if self.config.ntfy_max_names:
                    out.append(f"{code} {what}{' '.join(names)}")
                else:
                    out.append(f"{code} {what}{len(names)} change(s)")
        return out + [f"{code} page unusable" for code in self.report.unusable]


def differences(
    view: _steps.StoreView, config: DailyConfig, as_of: datetime, precedence: Sequence[str]
) -> dict[str, int]:
    """Index -> the instruments that are in one only of the newest file composition and of
    Wikipedia's, on the first day both are in force; indices without such a day are left out. A
    symbol without instrument is in neither: it is counted as unresolved."""
    snapshots, out = view.inputs.snapshots, {}
    files = [code for code in precedence if code in _steps.file_codes(view.published)]
    for rule in config.composition_rules():
        mine = snapshots.filter(pc.equal(snapshots["index_code"], rule.index_code))
        by_source = mine["source_code"]
        of_files = mine.filter(pc.is_in(by_source, value_set=pa.array(files, pa.string())))
        of_wikipedia = mine.filter(pc.equal(by_source, SOURCE))
        if not of_files.num_rows or not of_wikipedia.num_rows:
            continue
        newest = pc.max(of_files["valid_date"]).as_py()
        day = max(newest, pc.min(of_wikipedia["valid_date"]).as_py())

        def in_force(table: pa.Table, codes: Sequence[str], day: date = day) -> set[str]:
            dates = table["valid_date"]
            since = pa.scalar(day - timedelta(days=DEFAULT_STALENESS_DAYS), pa.date32())
            recent = table.filter(
                pc.and_(pc.greater_equal(dates, since), pc.less_equal(dates, pa.scalar(day)))
            )
            rows = membership_intervals(
                recent,
                view.identifiers,
                index_code=rule.index_code,  # noqa: B023 - called in the loop only
                as_of=as_of,
                precedence=tuple(codes),
            )
            return {
                r["instrument_id"]
                for r in rows.to_pylist()
                if r["valid_from"] <= day and (r["valid_to"] is None or day < r["valid_to"])
            }

        theirs, ours = in_force(of_files, files), in_force(of_wikipedia, [SOURCE])
        if theirs and ours and theirs != ours:
            out[rule.index_code] = len(theirs ^ ours)
    return out
