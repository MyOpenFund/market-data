# Changelog

## Unreleased

- **`price_history`: an action left out because a repair emptied it says so.** New last column
  `repaired_at` in `left_out` (null: the source's own content), and a new key `left_out` in
  `PriceHistory.repaired`. The other columns and counts keep their meaning.
- **The daily report says when the nightly check of the price repairs itself failed**: its `repairs`
  gets the key `failed` (the error's type) and the Markdown line reads "not checked", instead of
  "0 checked; overwritten: none". The run was already `degraded` (`repair_check_failed`).
- **A ticker one company held inside the asked range and another holds today raises
  `AmbiguousInstrumentError`** with both, in `prices` and `price_history`, when neither the range's end
  nor its start names it. It gave today's holder and its prices without a word. Pass an ISIN, a FIGI
  or an instrument id, or a range that ends or starts while the company held the ticker. Unchanged: a
  ticker the range's end or start names, so any range up to today, and one that only today's holder
  held. The rule is the same for the other labels (ISIN, CIK, FIGI).

## 0.4.2 (2026-12-28)

Upgrading from 0.4.1: no new setting. A daily job on a store that holds price repairs needs the copies
`repair apply --write` left in `MOF_MARKET_REPORTS`: without them its runs end `degraded`
(`repair_unread`) until the applied file is put back at `runs/<run id>/repair.csv`. Look at the
`repairs:` line of a dry run first. `price_history` may give an earlier `known_at` to a repaired value.
In `prices` and `price_history`, a ticker that was "unknown" may now be found, or refuse the call with
`AmbiguousInstrumentError`.

- **`price_history` dates a repaired value like the one it replaces**, no longer from the instant of
  the repair, so a backtest that honours `known_at` has no hole there. New column `repaired_at` in
  `prices` and `actions` (null: the source's own value), counted by `PriceHistory.repaired`. An action a
  repair added is known from its ex-date's open on the calendar of `mic`. A source's own late
  correction keeps the date it was collected; its old value sent again is no correction. An
  `as_of` before the repair still gives the old value. `api.prices` is unchanged.
- **A ticker that lived only inside the asked range is found** by `prices` and `price_history` (a
  company listed after `start` and delisted before `end` was "unknown"). When the range's end, its
  start and today name nothing, the days in between decide: one instrument is taken, several raise
  `AmbiguousInstrumentError`.
- **`load_catalog`, `load_exposure_groups` and `search_catalog` refuse an unknown catalogue `code`**
  with a `ValueError`, as `catalog_info` does, before any file is opened. It was a
  `FileNotFoundError`, or a path outside the catalogue folder for a code with `../`.
- `price_history`, documentation: an action announced before its ex-date is not returned while
  `as_of` is before that date; on a session where the price currency changes, a rebuilt total return
  differs from `prices(adjust="total_return")`.
- **The daily job checks the price repairs every night**: a repaired value that a later row of its
  source replaced ends the run `degraded` (`repair_overwritten`, exit code 3), and so does an applied
  repair whose copy cannot be read (`repair_unread`). The report (`repairs`) and the notification name
  the repair by its file's hash, with a count. No setting: it reads the store's ledger and the copies
  `repair apply --write` leaves in `MOF_MARKET_REPORTS`. README, "Daily job".

## 0.4.1 (2026-12-27)

Nothing to do when upgrading from 0.4.0: no setting, contract or default changes.

- **`market-data repair`, orders of kind `spin_value`**: give one spin-off row its own value, from the
  first stored close of the share spun off, from a source you cite, or none when it is unknown (a
  reader then sees `spin_off_unvalued`). A missing currency is filled with it, and a missing basis
  when the value comes from the store. All the orders of a day are judged together: the share must
  move less that day with them (`value_not_shown`).
- **`repair draft` accepts a scale whose highs and lows are partly off the cent grid** (at least half
  on it, `min_on_after_extremes`) when its opens and closes are both on it: trades below the cent
  make highs and lows. Opens and closes still need 90 %.
- The move `repair draft` reads across a day counts stock dividends, and takes several ex-dates
  between two closes in order.

## 0.4.0 (2026-12-27)

Nothing to do when upgrading from 0.3.0: no setting, contract or default changes.

- **`api.price_history(instruments, start, end, ...)`**: raw closes with the instant each became
  known, and the splits and dividends to apply to them, from a store or a live source, read as
  `api.prices` reads them. For a backtest that rebuilds its own returns: they equal
  `prices(adjust="total_return")`. Actions it does not apply are listed in `left_out`, with the
  reason, and inputs without a row in `prices` in `missing`. `api.prices` is unchanged. What each
  value means: `docs/PUBLIC_API.md`.
- **Find an ETF in ordinary words**: `etf_catalog.search_catalog("long US Treasuries")` gives TLT and
  VGLT. Every word must match; what a fund leaves out ("ex US") never counts as what it holds; no
  match is an empty list. `load_exposure_groups()` says each of the 96 exposure groups in plain
  words (new package data `exposure_groups.csv`), `catalog_info()` gives the day the list was chosen
  and its selection bias.
- **`api.price_spans(instruments, store=...)`**: which sources of a store hold prices of an
  instrument, and their first and last session.

## 0.3.0 (2026-12-27)

Upgrading a store and a job from 0.2.0: README, "From 0.2.0 to 0.3.0".

- **Requires `myopenfund-open-data-store>=0.6.0,<0.7`** (`prices` 1.2.0 with `volume_exact`); the
  image builds against 0.6.0 (`OPEN_DATA_STORE_VERSION`). Move the NAS store stack to 0.6.0 with it:
  drain `landing/` first, then the first 1.2.0 `prices` batch that writes a row before the readers
  move (open-data-store `docs/MIGRATION.md`, "0.6.0").
- **`market-data repair`**: change wrong stored prices or actions, once. `repair draft` turns orders
  (a price series, a range, a factor) into a private CSV of changed values and refuses a scale that
  does not show on the price grid, a range a day off, a ticker without its instrument and series;
  `repair apply --file F --sha256 H` checks every old value against the store, exactly, and lands
  the new rows known from that instant (a read at an earlier date still gives the old value);
  `repair verify` says the store holds them. A second application is refused. Removing a row is not
  possible yet. See the README.
- **`volume_exact` on every price row** once open-data-store's `prices` is 1.2.0: the volume as
  Massive or Tiingo sent it (fractional shares kept; a float, so an integer past 2**53 is the
  nearest one), a history file's whole shares (none for a negative volume); `volume` stays the
  rounded integer. It rides with the row it came with and is never compared: decimals that move
  while the rounded volume stays the same make no correction row, no duplicate conflict and no
  tie conflict. The raw schema gains an optional `volume_exact` (an adapter may leave it out).
  `api` (notebooks, the MCP) reads a store published before the column with it null. Release: together with the
  open-data-store release that carries `prices` 1.2.0, which an earlier market-data must not
  run against: on a store born at 1.2.0, its NULLs then this release's values for the same rows
  are a `conflicting_republish`. Cross-version batches are quarantined (open-data-store
  `docs/MIGRATION.md`); sessions published before do not gain the value (`dropped_enrichments`).
  The daily JSON report counts them under `publish` as `dropped_enrichments` (rows; the night's
  outcome unchanged). A negative or non-finite `volume_exact` stated by an adapter becomes null,
  so the store never refuses the whole batch for it.
- **NAS recipe: the catalogue password goes through `PGPASSWORD`**, no longer in
  `OPEN_DATA_STORE_CATALOG` (as the store stack).
- **`docs/PUBLIC_API.md` declares the whole public surface**: what myopenfund-mcp imports (the
  live adapters, their errors and constants, `api.prices` and its errors), the notebook API
  (`market_data.api.__all__`), the 0.3.0 ETF catalogue names, the commands, the entry-point groups
  and the environment names the NAS stack sets. `tests/test_public_api.py` fails CI when a listed
  name goes, a call its users make is no longer accepted, a constant changes value, an error
  changes base, an attribute, output column or message the MCP reads changes, or a command, entry
  point or environment name goes. Two private helpers the MCP calls (`api._resolve_inputs`,
  `api._read`) are listed and flagged: held to the same promise until a public resolver exists.
- **ETF catalogue `mof_etf_v1`** (package data): 120 US-listed benchmark ETFs, public facts only.
  New command **`market-data profiles`** checks each entry against SEC N-CEN, the SEC
  series/class and ticker files, EDGAR forms and OpenFIGI, and lands `instrument_profiles`,
  `catalog_members` and SEC identifiers (open-data-store 0.5.0 contracts). New source
  `mof_catalog`. Requires `MOF_SEC_USER_AGENT`.
- **Breaking configuration: `MOF_DAILY_VERDICT_UNIVERSE` defaults to `indices,catalog`** (was
  `indices`): the nightly verdict also checks the catalogue's members (from their first price,
  ended only on delisting evidence; guard `catalog_empty`). A store must approve
  `instrument_profiles:1` and `catalog_members:1` and publish the profiles first, or set
  `MOF_DAILY_VERDICT_UNIVERSE=indices`. New `MOF_DAILY_VERDICT_CATALOGS`.
- **`volume_basis`** on every price row (open-data-store `prices` 1.1.0): Massive
  `extended_23h` from 2026-12-07 (adapter argument `extended_volume_from`), unknown before; a
  history file from its manifest `volume_basis`. New quality issue `volume_basis_junction`
  (`MOF_DAILY_VOLUME_JUNCTION_MAX_RATIO`, default 3.0).
- **Junction check per history-file source**: with several exports (stocks, ETFs), each one's
  junction with the daily source is checked (was the first only).
- `acceptance.compare_distributions`: two sources' distributions and splits per ex-date
  (0.5 % default tolerance).
- **Fix: `map --write` is refused (exit 1) while an `instrument_identifiers` batch waits in the
  landing.** The second of two writing maps did not see the first's new ids and minted others for
  the same companies; once published, every later map was refused. Publish between the two.
- **Fix: `load-history` reads the published index snapshots itself** when the store is configured:
  a corrected past composition is dated at its load and the removed member leaves it (was: dated
  back to the snapshot, the removed member kept, unless `--previous-snapshots` was given). An
  identical reload lands no snapshot row.
- **Fix: `daily` no longer asks Tiingo for a ticker the member has lost.** When Massive's newest
  active list gives the member's composite FIGI to other tickers only, the request is dropped
  (counted in `skipped_conflict`) and the gap stays (was: the prices of the company that took the
  ticker were stored as the member's, outcome `ok`). Still open: a delisted member, in no active
  list any more, whose ticker another company takes.
- **Fix: a renamed catalogue ETF no longer leaves the nightly verdict silently.** An ETF whose
  ticker is in Massive's inactive list keeps its place while the newest active list still carries
  it (its composite FIGI under any ticker, or its ticker without one), and when there is no active
  list: its missing sessions degrade the night (`unmapped` or `missing`).
- **Fix: the old ticker of a company renamed before the archive starts no longer blocks its new
  one** (`openfigi_shared`). Massive's inactive list carries the old ticker with the composite FIGI
  of the live one. When the old ticker is listed but never priced (no span, no open published
  window, no manual row) and every sighting of that composite ended strictly before the UTC load
  date (`delisted_utc` + 1 day at or before it), it no longer claims the composite, so the live
  ticker maps. Anything less certain still claims: an old ticker priced now or in an earlier run, a
  delisting still ahead, a sighting without a delisting date (such as `BF.Bw`), the same composite
  also on the active list, an export source, a run without spans. Only composite sightings count:
  an old ticker also on the active list without a composite FIGI there no longer claims. Limits: a rename that happens
  while both tickers are in the archive is still blocked, and so is a rename whose old ticker's
  sessions are backfilled later (the published window stays; the live one stops growing). Those
  still need a reviewed `manual` row; a rule for them is a separate decision.
  Migration (the 71 rename rows of 2026-12-02): remove a `manual` row only after a dry-run `map`
  with that row removed shows its series mapped on the same `instrument_id`, with no instrument
  minted and no `openfigi_shared`, and only where the row's `valid_date` is the series' span start
  (a later date was a reviewed cut). The run that is given
  the file closes the removed rows; a run without `MOF_MARKET_MANUAL_MAPPING` keeps them in force.
- **Index compositions from Wikipedia.** New command **`market-data compositions`**: the members of
  the S&P 500 and the Nasdaq-100 since 2015, dated, checked (dated changes against the list of
  members) and linked to instruments, without any private export. New source `wikipedia` (CC BY-SA
  4.0, attribution required). Requires `MOF_WIKIPEDIA_USER_AGENT`, and `index_snapshots:1` and
  `index_changes:1` approved in the store.
- **`daily` reads them itself with `MOF_DAILY_COMPOSITIONS=wikipedia`; off by default**, and then
  nothing changes but two empty report keys (`composition_status`, `composition_changes`). When it is
  on: the job also publishes the `index_snapshots` and `index_changes` batches waiting in the
  landing (a history load's included); a `MOF_DAILY_SNAPSHOT_PRECEDENCE` that is set must include
  `wikipedia`, last, or the job refuses to start; a conflict between the two pages of an index that
  lasts more than `MOF_COMPOSITIONS_CONFLICT_SESSIONS` sessions degrades the night
  (`composition_conflict`), and so does a failure of the step (`composition_error`), which never
  stops the night. Other settings: `MOF_COMPOSITIONS_SINCE`, `_LAG_SESSIONS`,
  `_REFRESH_DAYS`, `_CORRECTIONS`.
- **Compositions since 2015 under the tickers of the time.** The package ships 102 reviewed
  corrections with their public references (ticker changes, mergers, dates a few sessions off): the
  list of members contradicts none of the changes since 2015 any more. **An S&P 500 history
  built before them is in `conflict` at every run (exit 3) until `market-data compositions --rebuild
  --write`**; no released version has built one.
  An entry that a later rename and its successor hid (`FOX`, September 2015) is found again.
- **`compositions` counts the members without an instrument by index and year**, on the run's record
  (`by_year` in `summary.json`, `members_by_year` in `compositions.json`): how far back a backtest on
  the resolved members sees more than the survivors.
- **`compositions --compare`**: every composition of your file sources since 2015 against Wikipedia's
  of the same date, by instrument, whatever the first date of Wikipedia's in the store. Asks nothing,
  lands nothing; counts by index and year, names in the private run directory only.
- **A composition history cut short is said**: when the store's begins after `MOF_COMPOSITIONS_SINCE`
  (a first build killed on its way, or a date moved back), on the command's line and in the notes of
  the night, with what completes it (`--rebuild`). It degrades nothing.
- **README quick start**: from an empty store to the members of an index on any day since 2015,
  without an export. A test runs its commands as they are.

### Also in 0.3.0: exit codes, schedule, Massive's 23/5 trade dates

- **Breaking CLI contract: exit codes.** Every command now exits 0 `ok`, 3 `degraded` and 1
  `error` (was 0, 1 and 2), the codes open-data-store's publisher uses. A usage error refused
  before any work (`UsageError`, a bad `daily` configuration, the job lock busy) now exits 1;
  argparse's own errors (an unknown option, a missing argument) still exit 2. A wrapper that
  reads the exit code must be updated.
- **`daily --allow-degraded`** maps only a degraded exit code to 0: a degraded run whose report
  could not be written now exits 1 (error) instead of 0.
- **Image schedule:** `DAILY_CRON` defaults to `30 4 * * 2-6` (04:30 Paris, was 03:30), after the
  US session is published (by about 20:20 ET on the Massive free plan since the 23/5 extended
  hours, probe 2026-12-11). A `.env` that sets `DAILY_CRON` is unchanged.
- **Publication delay:** `MOF_DAILY_PUBLICATION_DELAY_MIN` defaults to `360` (was `120`): a
  16:00 ET close is due at 22:00 ET, after the Massive free plan publishes it (by about 20:20 ET
  since the 23/5 extended hours, probe 2026-12-11). A run before 22:00 ET no longer asks the session of the day (Massive answers 403, read as
  an error); the next run takes it. A `.env` that sets the variable is unchanged.
- **A session Massive has not published yet** (HTTP 403 "today's data before end of day" on the
  grouped call, for a session that is still Massive's current trade date) ends `daily` degraded
  with `session_not_published` (was an error, as a refused key); the next run asks it again. Any
  other 401/403 stays an error. New `MassiveNotPublishedError` (a `MassiveError`, not a
  `MassiveKeyError`) and `MassiveAdapter.trade_date()`.
- **Fix: Massive per-symbol daily bars dated one day early from 2026-12-07.** With 23/5 trading
  Massive stamps a daily bar `t` at 21:00 ET on the evening before (the start of its trade date)
  instead of midnight ET. A per-symbol `fetch --kind prices` dated each bar by the New York date
  of `t`, so every bar from 2026-12-07 landed on the previous day. Bars are now dated by Massive's
  trade date (the New York date, the next day from 21:00 ET); bars stamped at midnight ET keep
  their date. Grouped fetches (the daily job) were not affected: they are dated by the requested
  session. A store that already published rows from such a fetch keeps them: the bar of a Monday
  sits on the Sunday before (findable by date), the others on the previous session with the next
  session's values (findable only by comparing with a fresh fetch). A fresh per-symbol fetch
  alone does not fix them: the store is append-only, and the build emits nothing for a fresh bar
  that matches a value already stored for its session, so a wrong restated row stays the newest
  one for its date. `market-data repair` (above) can set such a close right; it cannot remove
  the bar that sits on a day without a session.
- **Massive per-symbol bars outside the requested range are kept out** under a new reason
  `outside_requested_range` (reported with the other kept-out reasons): a bar whose trade date
  falls outside the fetch's `requested_from..requested_to` no longer lands in the store, so a
  misread stamp cannot put a bar on another session unnoticed.
- **`daily --check` notes an unset `NTFY_URL`** (`note: NTFY_URL not set (every run is silent)`):
  information only, the check still passes; the daily job runs without it, silently.
- **Image entrypoint:** an invalid `DAILY_CRON` now exits 1 (configuration error, the 0/3/1
  contract) instead of 2.

## 0.2.0 (2026-12-02)

The daily job.

- **New command `market-data daily [--write] [--check] [--allow-degraded]`:** one run covers the
  sessions closed and published since the last run (symbols, prices, corporate actions, mapping,
  publication, build, coverage verdict), writes a JSON and a Markdown report, and notifies.
  Dry run unless `--write`; `--check` validates the configuration and the environment only.
  Exit codes: 0 ok, 1 degraded (0 with `--allow-degraded`), 2 error.
- **Configuration:** every parameter is an environment variable with a default (`MOF_DAILY_*`),
  plus `MOF_MARKET_EXCEPTIONS` (reviewed exceptions file) and `NTFY_URL`. See the README.
- **Container image** (`ghcr.io/myopenfund/market-data`) with a built-in scheduler, built by a new
  `image` workflow, and a compose recipe with a `.env.example` under `deploy/nas/`.

Upgrading: no contract change; nothing runs unless you start the daily job.

## 0.1.2 (2026-12-02)

Decimal volumes.

- **Massive and Tiingo:** a decimal (fractional-share) volume is no longer a `bad_volume`.
  Massive now sends one on nearly every liquid ticker, so 0.1.1 kept out 80-94 % of a grouped
  day.
- **New setting `volume_rounding`** (adapter argument, or `MOF_MARKET_VOLUME_ROUNDING`):
  - `nearest` (default): nearest whole share, ties to even;
  - `floor`;
  - `reject`: the 0.1.1 behaviour.
- **Range check first:** the range is checked on the value as sent, before rounding, so a
  negative decimal stays out. The raw archive keeps the exact value.

- **On record:** a build's line and its run record (`summary.json`, `parameters`) name the rule,
  and the live API (`prices`, `none` profile) follows the same variable.
- **History files stay strict:** a decimal volume there still keeps the row out. A fraction in an
  export more likely means a damaged file.
- **Duplicates:** the rule applies before duplicate bars are compared. Two bars of one key that
  differ only in the decimals of their volume can become one row (`duplicate_row`) instead of a
  conflict.

Upgrading: no contract change, no re-fetch. A Massive archive fetched under 0.1.1 builds its
missing rows on the next `build`. Choose the rule once per store: rebuilding published sessions
under another rule conflicts with the published rows. Sessions that 0.1.1 kept out now publish with their session close as
`known_at`. That is not look-ahead (the data was fetched then), but an as-of backtest run before
the upgrade will not match one run after it.

## 0.1.1 (2026-12-01)

Instrument lookup (MyOpenFund chantier 4).

- **Inputs:** `prices` (server profile) accepts ISINs and exchange-qualified tickers (`"SAP GY"`).
  Labels are resolved on the requested range's end, then its start, then today.
- **Ambiguity:** `AmbiguousInstrumentError` carries `candidates` (`Candidate`: qualified tickers,
  name, ISIN, composite FIGI, life) and lists them in its message.
- **Mapping:**
  - A reviewed (manual) series keeps the labels its own composite FIGI gives when the review maps
    it there.
  - A delisted listing's history-file labels are dated to its life, and the published open row is
    closed. A listing counts as delisted when its last quote is at least `delisted_after_days`
    (default 10) before the file's date, across every series of the instrument.
- **`map --listings`:** exchange-qualified tickers from OpenFIGI (one job per new instrument).
- **`link_issuers`:** a ticker row closed within `max_staleness_days` of `as_of` counts as current.

Upgrading: run `market-data map --listings --write` once on an existing store, then publish the
`instrument_identifiers` batch. No contract change.

## 0.1.0 (2026-11-30)

First release.
