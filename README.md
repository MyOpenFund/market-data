# market-data

Market-data producer for [MyOpenFund](https://github.com/MyOpenFund). It fetches daily prices,
corporate actions and identifiers through pluggable source adapters, keeps every raw answer in an
immutable archive, maps provider symbols to opaque instruments, and writes look-ahead-free
batches into [open-data-store](https://github.com/MyOpenFund/open-data-store), whose recipes then
serve point-in-time index membership, prices and total returns for backtests. It also loads a
history export in a public file format, and ships the acceptance computations that check a
backtest universe for look-ahead and survivorship bias.

## Principles

- **Bring your own source.** The repo ships code: adapters, a source registry, the history-file
  loader. It ships no data. You use your own provider accounts and keys (environment variables,
  never logged, never in an error message).
- **Your data, your terms.** Prices are fetched for your own use, with your own keys. Every
  source carries descriptive licence flags (see Licences); nothing here enforces them, no row is
  dropped, hidden or refused because of one. What you do with the data is your responsibility.
- **Look-ahead-free.** Every fact carries the time it became known (`known_at`), from the exchange
  calendar (session close in UTC) or the fetch time of a correction. Dated rows from a private
  export are keyed by opaque tokens; their labels are published only as identifier observations
  known at load time.

## Install

From PyPI (Python 3.11 or later):

```
pip install myopenfund-market-data
```

This pulls `myopenfund-open-data-store[writer,recipes,publisher]` 0.6.x (0.6.0 or later).

## Try it: prices in a notebook (`none` profile)

With your own free [Tiingo](https://www.tiingo.com) key in `TIINGO_API_KEY`:

```python
from datetime import date
from market_data.api import prices

prices(["AAPL", "MSFT"], date(2024, 1, 2), date(2024, 3, 28))  # raw daily closes
prices(["MSFT"], date(2024, 1, 2), date(2024, 3, 28), adjust="total_return")
```

Nothing is stored: the data is fetched with your key, built in memory and returned to you (only
Tiingo's quota state is kept, see `MOF_MARKET_STATE_DIR`). Inputs are the source's own symbols
(Tiingo writes a class share with a hyphen, as `XXX-B`). Rows are keyed by an in-memory id
(`live:tiingo:MSFT`, not a store instrument id) and your input. `source="massive"` uses
`MASSIVE_API_KEY` instead, within that plan's history window; `api_key=` passes a key directly.

With `adjust="total_return"`, the store's recipes build a total-return index (base 1.0 on the
first session of the range with a price) from raw closes and corporate actions, with the recipe's
`flags`. Vendor-adjusted prices are never used.

On a store (`profile="server"`), inputs may be tickers (plain, or qualified by their exchange:
`"SAP GY"`), ISINs, CIKs, FIGIs or instrument ids (`mof:...`), resolved through the latest mapping
on the requested range's end, then its start, then today, then any day in between: a reused ticker
names whoever held it at the end, or else at the start, of the range, and a delisted company is found by
its ticker over any range that touches its life, even one it was listed and delisted in. A label naming
several instruments on one of these dates, or in between when none of them names any, raises
`AmbiguousInstrumentError`, and so does a ticker that neither the end nor the start names, one company held
inside the range and another holds today. Its `candidates` (and message) list each one's qualified
tickers, name, ISIN, composite FIGI and life, so the caller can ask which one; never a silent
pick. The answer is keyed by `instrument_id` only and
read as known at `as_of` (only the requested instruments' series are read). Every source is
read; where two sources hold one instrument, pass `precedence=["my_export", "massive"]` (the first
source with a row wins per session; see "Your own data" for the default); `source=` keeps one
source only. Errors are `ApiError` subclasses (`MissingKeyError`, `UnknownInstrumentError`,
`AmbiguousInstrumentError`, `AmbiguousSourceError`, `NoDataError`). See the docstring of
`market_data.api`.

## Quick start: the members of an index, without any export (`server` profile)

From an empty store to the members of the S&P 500 and the Nasdaq-100 at any date since 2015. It takes
a [Massive](https://massive.com) key (the free plan is enough: its tickers say which instrument an
index symbol is) and a contact address, which Wikipedia asks for. `tests/test_end_to_end.py` runs the
commands of this section as they are, on recorded pages.

Settings, and the tables the store accepts:

```bash
mkdir -p ~/market-store
export OPEN_DATA_STORE_DATA_ROOT=~/market-store
export OPEN_DATA_STORE_CATALOG=~/market-store/catalog.ducklake
export MOF_MARKET_ARCHIVE=~/market-store/archive
export MOF_MARKET_REPORTS=~/market-store/reports
export MOF_MARKET_ADAPTERS=massive
export MASSIVE_API_KEY=your-key
export MOF_WIKIPEDIA_USER_AGENT="my-market-store/1.0 (jane@example.org)"
for table in sources instrument_identifiers index_snapshots index_changes prices corporate_actions fetch_log
do
    open-data-store contracts approve $table 1 --by me
done
```

The tickers and one session of prices, mapped to instruments. Put the last session that is over: a
member that entered after it has no instrument yet.

```bash
market-data fetch --source massive --kind symbols --write
market-data fetch --source massive --kind prices --date 2026-12-21 --write
market-data map --no-existing --write
open-data-store publish
```

The compositions, four requests to Wikipedia:

```bash
market-data compositions --write
open-data-store publish
```

Who was in the S&P 500 on a day:

```python
from datetime import UTC, date, datetime

from open_data_store.market.membership import membership_intervals, unresolved_members
from open_data_store.market.store import load_market_inputs
from open_data_store.reader import Store

now = datetime.now(UTC)
with Store.open() as store:
    market = load_market_inputs(store, as_of=now)
spx = {"index_code": "SPX", "as_of": now, "precedence": ["wikipedia"]}
intervals = membership_intervals(market.snapshots, market.identifiers, **spx).to_pylist()
missing = unresolved_members(market.snapshots, market.identifiers, **spx).to_pylist()


def members(day):
    """The instruments in the index on ``day``."""
    return {
        row["instrument_id"]
        for row in intervals
        if row["valid_from"] <= day and (row["valid_to"] is None or day < row["valid_to"])
    }


print(len(members(now.date())), "members today")
print(len(members(date(2016, 6, 30))), "members of June 2016 have an instrument")
print(len(missing), "symbols had none at some time:", missing[0]["source_symbol"], "...")
```

With the prices of one session of December 2026, that is the 503 members of the day, and 336 of the 505
of June 2016: the others were bought, failed or left since. They are listed, without an instrument: a
backtest on the 336 would see the survivors only. Read "What it does not say" under "Index
compositions from Wikipedia" before one.

The first fetch takes some minutes on the free plan (five requests a minute). `map` may exit 3
(`degraded`): some tickers of the whole market have no instrument. It matters for a member only:
`unresolved_today` on the line of `compositions` counts those of today.

From there, `market-data build --source massive --write` and a publish put the fetched prices in the
store, and the [daily job](#daily-job) with `MOF_DAILY_COMPOSITIONS=wikipedia` keeps both up to date.

## Environment variables

| Variable | Used by | Meaning |
|---|---|---|
| `TIINGO_API_KEY` | Tiingo adapter, `prices()` | Your Tiingo key. Required for Tiingo. |
| `MASSIVE_API_KEY` | Massive adapter, `prices(source="massive")` | Your Massive key. Required for Massive. |
| `OPENFIGI_API_KEY` | `map --openfigi`, `map --listings` | Optional. Without it the resolver stays within OpenFIGI's keyless quota (25 requests a minute, 10 jobs per request); with it, 250 and 100. |
| `MOF_MARKET_ADAPTERS` | CLI | Comma-separated source codes of the adapters allowed (e.g. `massive,tiingo`). Unset: none. Others are never imported. |
| `MOF_MARKET_ARCHIVE` | CLI | Root of the raw archive (default for `--archive`). No default; must not be inside a git checkout. |
| `MOF_MARKET_REPORTS` | CLI | Private directory for run records and reports (default for `--reports`). Required by every `--write` and by `report`. Must not be inside a git checkout. |
| `MOF_MARKET_TOKEN_SALT` | `load-history` | Secret salt (at least 16 bytes) for the opaque tokens of a history file. Keep it on the store host. |
| `MOF_MARKET_MANUAL_MAPPING` | `map` | Optional path to a reviewed CSV (`source_code`, `source_symbol`, `instrument_id` or `composite_figi`, `valid_date`, `valid_to`, `link_reason`) that overrides the automatic mapping for the series it names. Private. |
| `MOF_MARKET_VOLUME_ROUNDING` | Massive and Tiingo adapters | How a decimal (fractional-share) volume becomes the store's whole-share `volume`: `nearest` (default, ties to even), `floor`, or `reject` (the row is kept out as `bad_volume`, the behaviour before 0.1.2). The raw archive keeps the exact value. Pick it once per store: a rebuild under another rule conflicts with published rows. |
| `MOF_SEC_USER_AGENT` | `profiles` | Required by `profiles`: the User-Agent the SEC's fair-access policy asks for, a name and a contact address (e.g. `Jane Doe jane@example.org`). Never defaulted, never logged. |
| `MOF_WIKIPEDIA_USER_AGENT` | `compositions`, `daily` with `MOF_DAILY_COMPOSITIONS=wikipedia` | Required to ask Wikipedia: the User-Agent Wikimedia's policy asks for, a tool name and a contact (e.g. `my-market-store/1.0 (jane@example.org)`). Never defaulted, never logged. |
| `MOF_MARKET_STATE_DIR` | Tiingo adapter | Where the provider quota state is kept across runs (`off` disables it). Default: the user cache directory + `myopenfund/market-data`. |
| `OPEN_DATA_STORE_DATA_ROOT` | CLI, `prices(profile="server")` | The store's data root; batches are dropped in its `landing/` (default for `--landing`). |
| `OPEN_DATA_STORE_CATALOG` | CLI, `prices(profile="server")` | The store's catalogue (published identifiers, coverage reads). |

Other open-data-store variables (publisher, catalogue tuning) are documented in its README.

## Operator commands (`server` profile)

`market-data <command>` runs on the store host. Every command is a **dry run** unless `--write`:
it computes what it can and writes nothing (`fetch` lists the requests it would make and the quota
they would spend). Each prints one summary line (counts, never a label) and exits 0 (`ok`), 3
(`degraded`; 0 with `--allow-degraded`) or 1 (`error`, or a usage error refused before any
work); argparse's own errors (an unknown option, a missing argument) still exit 2. Common
flags: `--write`, `--allow-degraded`, `--archive`, `--reports`, and `--landing` for
the commands that land batches. `--source` takes the adapters shipped here (`massive`,
`tiingo`); an adapter from your own package is driven through the Python API
(`market_data.pipeline`).

The order of a run, the publisher (open-data-store's `publish_pending`) landing the batches
between the steps that read the store:

0. `declare --from-manifest DIR --write` and `declare --installed CODE... --write`, publish
   (a store's first `sources` batch must be approved; every landing also writes its own);
1. `load-history --write` (once per export), `map --write --no-existing` (the first mapping),
   publish;
2. `fetch --write` (symbols, prices, actions: as many as the plan allows), `map --write` (reads
   the published identifiers), publish, `build --source ... --write` (restricted to the
   published mapping), publish;
3. `index-reference --export DIR --public-changes FILE... --write`, publish (after `map`, before
   `report`; rerun it each quarter, see below);
   Without an export, `compositions --write`, publish (after `map`) gives the members of the
   S&P 500 and the Nasdaq-100 (see "Index compositions from Wikipedia");
4. `report --index CODE --write` (with `--precedence my_export massive` once a provider
   overlaps the history: two sources for one instrument and session refuse a coverage without
   it).

The raw archive (`MOF_MARKET_ARCHIVE`) must sit on a local filesystem that supports hard links
(each answer is written to a temp file, then linked into place, never overwritten): not a share
mounted without hard-link support. Fetch a session once the provider has published it: a
session fetched right after its close may come back empty and is logged as fetched; while no
member has a price that day the store's coverage counts the session `session_not_published`,
never a delisting; fetch it again later (`report --index` without `--as-of` leaves out a
session not closed yet).

Load a history file (format below). A published composition that the export corrects is restated
at the load time, never backdated: the published snapshots are read from the store when it is
configured (`OPEN_DATA_STORE_DATA_ROOT` and `OPEN_DATA_STORE_CATALOG` both set; a dry run reads
them too), or from `--previous-snapshots PARQUET` when given. Publish a load before loading its
correction. `--max-non-session-share` sets the tripwire for dates that are not exchange-local:

```
market-data load-history --dir /private/exports/2026-11 --write
```

Fetch into the raw archive (`--kind prices|actions|symbols`; `--date D` or `--from D --to D`;
`--symbols` for a per-symbol fetch, else the whole market where the source offers it):

```
market-data fetch --source massive --kind prices --date 2026-11-20 --write
```

Map provider symbols to instruments (defaults: the newest history load's observations and spans,
plus the archived symbols and prices of every allowed adapter, and the identifiers already
published; `--no-existing` is required for a first mapping and refused once the store holds
identifiers, unless `--allow-remint`, which is dangerous: every instrument gets a new id;
`--openfigi` asks OpenFIGI;
`--listings` asks OpenFIGI the exchange of each instrument without one, by its composite FIGI, and
adds its exchange-qualified ticker: once per instrument, a re-run asks nothing more). Publish
between two writing maps: `map --write` is refused while an `instrument_identifiers` batch waits in
the landing, since the new ids in it cannot be read yet and would be minted a second time:

```
market-data map --openfigi --write
open-data-store publish
market-data map --listings --write
open-data-store publish
```

A history file's labels (ticker, ISIN, name...) of a delisted listing are dated to its life (first
to last quote), never open next to a later reuse of its ticker. A series mapped by the reviewed
manual file keeps the labels its own composite FIGI gives when the review maps it to that
instrument (a venue cut of one company); otherwise none.

Build `prices`, `corporate_actions` and `fetch_log` batches from the archive of one source,
restricted to its mapped universe (`--identifiers PARQUET` instead of the store's;
`--all-symbols` for every archived symbol):

```
market-data build --source massive --write
```

Merge the newest piece of each step into `<run_id>-report.json` / `.md`, with the store's
coverage of one index (`--as-of`, `--precedence`, `--snapshot-precedence`,
`--staleness-days`, `--max-missing-share`,
`--min-delisting-gap-sessions`; defaults are the store recipes'). Without `--index` the report is
degraded (`coverage_not_run`):

```
market-data report --index SPX --as-of 2026-11-20T22:00:00+00:00 --write
```

Publish the index reference data of a history export's indices (`--export DIR`, the export
`load-history` read). `--public-changes FILE...` takes one or more CSV files of public dated
changes, with the header
`index_code,change,ticker,name,effective_date,reason,reference,evidence_source`
(`change` is `add` or `remove`). Each row is confirmed only when exactly one member of the
matching month-end snapshot transition fits its ticker, then its name; a row that fits none or
several stays unconfirmed and is counted, not published. Rows giving the same change of the same
member with the same normalised date (twice, or on the review's Friday and on its effective
Monday) confirm once, the others are counted as `public_duplicates`; the same member with two
distinct dates is a conflict and stays unconfirmed. The snapshot counts (`snapshot_adds`,
`snapshot_removes`, `transitions_unconfirmed`) are by export member id, so a member whose id
changes (a rename, a venue change) counts as a remove and an add: they overstate the undated
changes. `--horizon-years N` (default 2) is how many calendar years past today the review
calendar is projected:

```
market-data index-reference --export /private/exports/2026-11 \
    --public-changes /private/changes/2026-q3.csv --horizon-years 2 --write
```

It publishes two contracts, both declared with origin `operator` (`--write` declares them
before landing): `index_calendar` (source `index_rules`: the review and rebalance events the
rules give, with the verified dates and exceptions applied) and `index_changes` (source
`index_public`: the confirmed changes, keyed by token, never by raw member id). `reason` and
`reference` are never published. They stay, with the raw member ids and the unconfirmed counts,
in the **private** run directory under `MOF_MARKET_REPORTS`: keep it off any shared path and out of
any git checkout. An identical rerun writes no row.

Rerun it each quarter, with the new public changes. A projected event that keeps its date
keeps its key (index, event type, effective date): it is restated with a later `known_at`
(status projected to rule or verified) and nothing is retired. A calendar retirement row
(`is_active = false`) is written only for a published active event of `index_rules` whose index
is one of this run's ruled indices, whose effective date is inside this run's range (1 January of
the first snapshot year to 31 December of the load year + `--horizon-years`), and whose key is no
longer in the new output, that is when a projection moves or disappears. An event outside that
range (a shorter `--horizon-years` than the previous run, or an earlier year) or of another index
is left as it is.

The changes are retired the same way: a published active `index_public` change of this export's
`snapshot_source_code` and of one of the export's indices that is not in the new confirmed set
gets a retirement row. So **a run must be given the complete set of public changes** (every
file, every quarter so far): a file left out retires the changes it confirmed. An index absent
from a later export keeps its rows.

Retirement needs the store to be configured (`OPEN_DATA_STORE_DATA_ROOT` and
`OPEN_DATA_STORE_CATALOG` both set), because the previous rows are read from it; without them no
previous rows are read and nothing is retired.

A dry run (no `--write`) reads the store's previous rows and declarations, when a store is
configured, exactly as a write does.

The package data (verified review dates and exceptions) is extended by editing the two CSVs under
`src/market_data/data/index_calendar/`. Each exceptions row must move one rule event (its
`rule_effective_date` is the rule's effective date for that index and event type) and have
`last_old_session` before `effective_date`; `index_calendar.validate_exceptions()` checks it, and
the calendar refuses a row that moves nothing.

Once published, `market_data.pipeline.store_coverage(membership_dates="reference")` reads the
membership dates from this reference data, and the acceptance module's
`equal_weight_index(rebalance="calendar", calendar=<the parent index's index_calendar rows>)`
rebalances on its review sessions.

See `market-data <command> --help` and the docstrings of `market_data.cli` and
`market_data.pipeline`.

## Repairing a stored price

A source can be wrong: a stretch of closes on another scale, a missing split, a dividend counted per
the wrong share. `market-data repair` changes such values in the store, once, from a file you have
read. The old values stay: a read as of a date before the repair still gives them. For a backtest,
`api.price_history` read since dates the new value like the one it replaces, and marks it
(`repaired_at`).

An order says what is wrong. `orders.json`, a list, kept private like the prices:

```json
[{"kind": "scale", "why": "closes off the price grid until the spin-off",
  "source_code": "my_export", "source_symbol": "t_0123", "instrument_id": "mof:0123",
  "as_of": "2026-11-01T00:00:00+00:00",
  "from": "2004-03-15", "to": "2004-08-02", "except": ["2004-05-03"], "factor": 2.71828}]
```

```bash
market-data repair draft --orders orders.json --out my-repair.csv    # prints the file's hash
market-data repair apply --file my-repair.csv --sha256 HASH          # a dry run
market-data repair apply --file my-repair.csv --sha256 HASH --write
open-data-store publish --tables prices_v1
market-data repair verify --file my-repair.csv --sha256 HASH
```

- **Kinds**: `scale` and `level` (prices × `factor`), `cash` and `spin` (an amount × `factor`, on a
  `day`; `cash` also names its `action_type`), `basis` (an amount per old share, `action_type` named
  too), `split` (add a missing one, `factor` new shares for one old). One table per file. A row
  cannot be removed. `draft` needs `MOF_MARKET_REPORTS`, where it leaves its evidence.
- **`spin_value`**: one spin-off row gets its own value, never the day's total on one row. The order
  names the `day` and the `action_seq`, and either the share spun off (`"spun_off": {"source_code",
  "source_symbol", "instrument_id"}` with `"shares_per_old"`, 0.05 for one share for twenty: its
  first stored close within 7 days × that), or an `"amount"` with the `evidence` it comes from;
  `"amount": null` says the value is unknown, and readers get the flag `spin_off_unvalued`. A missing
  currency is filled, and so is a missing basis for a value from the store. To move a value, put both rows' orders in one file. Together they must make the
  share move less that day (`value_not_shown`), unless the day is in `reviewed_days`: a weak test,
  so read `move_before` and `move_after` in `draft.json`, and check that each value is on its own row.
  Also refused: no close of the new share in time (`no_first_close`), a stored ratio that differs
  (`ratio_differs`), two currencies (`other_currency`), and on the day of a split or a stock dividend
  a row without a basis (`basis_missing`) or, for a value from the store, not per old share
  (`basis_not_old_share`: add a `basis` order to the file).
- **An order names its series and its instrument**, never a ticker alone: two companies can share
  one. `as_of` is when you read the store: rows known since then refuse the order, and so does a row
  a repair already wrote (`row_already_repaired`), unless the order says `"again": true`.
- **A scale must show.** US closes are in 64ths, then in cents: they are off that grid before the
  repair and on it after, or the order is refused (`scale_not_shown`); highs and lows, which trades
  below the cent can make, may be half off it when the opens and closes are on it. The move across
  each end of the range must shrink, to about 25 % at most (`edge_not_closed`), and no day inside may
  look already right (`jump_inside`); a split must show in the closes of its day (`split_not_shown`). A day you
  have checked yourself goes in `reviewed_days`. The grid says nothing of a whole factor
  (2, 8, 1/15), of another currency or of fewer than 30 closes (`grid_cannot_tell`), and a range over
  the whole series has no end to judge (`no_edge`): `evidence`, a sentence kept as the reason of
  every line, takes its place. A factor near 1 on a volatile share can leave twenty days to look at:
  they are listed in the run's `draft.json`. Another price series of the same
  instrument in the range must be named in `other_series` (`range_spans_series`).
- **Applied once.** Refused as a whole when the file is not the one of the hash, when one old value is
  not exactly the one stored, when it is already applied, when the series is another instrument that
  day, or while a `prices` or `corporate_actions` batch waits in a landing. `--write` holds the daily
  job's and the publisher's locks. The store keeps the log (`lake.ref.batches`, producer
  `market-data-repair`, a run id ending with the hash).
- **Undo**: the same file with `old_value` and `new_value` swapped. An added split cannot be undone.
- **Private**: what is printed holds counts and codes. The evidence, the refused lines and a copy of
  the file go to the run's directory under `MOF_MARKET_REPORTS`.
- **Checked every night** by the daily job (below): a later row of the source can overwrite a repair.
- `volume` is not repaired. A correction the source sent before the repair, but built after it, is
  older than the repair and stays hidden behind it.

## Daily job

`market-data daily` runs the whole daily cycle in one command, for a cron or a container. Like
every operator command it is a dry run unless `--write`:

```
market-data daily --check            # validate the configuration and the environment, change nothing
market-data daily                    # dry run: plans and computes, writes nothing
market-data daily --write            # the real run
market-data daily --write --allow-degraded
```

Exit codes: 0 `ok`, 3 `degraded` (0 with `--allow-degraded`, unless the report could not be
written), 1 `error` or a usage or configuration error refused before any work. The run prints
one summary line (counts, never a label).

**Run order, in outline.** Preconditions first (the daily source declared, a published mapping
for it, the market contracts approved, a readable exceptions file). Batches left by an
interrupted run are published first, after a catalogue dump (one dump per run, before its first
publish; old dumps are pruned at the end). Then the sessions to do are worked out from the
store's prices; more than `MOF_DAILY_MAX_CATCHUP_SESSIONS` is an error (a manual catch-up is
needed), never a silent quota spend. The daily source is fetched (prices per session, corporate
actions, symbol lists when stale), mapped, published, built and published. A first verdict is
computed; Tiingo is then asked for the unexplained gaps within its budget, with its own mapping
rows, build and publish, and a final verdict closes the run. A `--write` run holds a job lock
(`<MOF_MARKET_REPORTS>/.daily.lock`): a second `--write` run started while one is active exits 1
at once (and sends no alert: the active run alerts for itself). A dry run or `--check` takes no
lock.

**Checked sessions and retries.** The verdict checks the sessions to do plus the last
`MOF_DAILY_GAP_RETRY_SESSIONS` sessions before them, never before the first session priced in the
read window; for each checked index, only the sessions from its first snapshot on (a newly added
index is younger, not empty). Of those retried sessions, only the ones holding a
`session_not_published` cell (no daily-source price at all for that session) are asked again from
Massive; every other gap goes to Tiingo, within its budget, unless Massive's newest active list
shows that the ticker is no longer the instrument's (its composite FIGI is listed under other
tickers only). That request is dropped (`skipped_conflict` in the report), the gap stays and the
night degrades. When a run's map changes the published Massive mapping (a symbol mapped late), the
Massive build covers the whole checked window, so the symbol's archived sessions are built too;
rows already published are skipped by the publisher.

**OpenFIGI.** The map asks at most `MOF_DAILY_OPENFIGI_MAX_JOBS` jobs a run. Every current
member's ticker (mapped or not) takes a member share of at least one and at most half the cap
(`cap // 2`), rotated night after night; every other job (the unmapped tickers and the mapped
tickers priced tonight) shares the remaining slots in one rotated pool; slots the pool leaves
unused go back to the members. Jobs not sent stay unresolved this night.

**Provider failures.** A provider call that fails (Massive or Tiingo answering an error, a 429
or a transport error still failing after the adapter's retries, an unusable answer, Tiingo's own
quota refusal, an OpenFIGI failure) does not stop the run: the archived data is used, the run
goes on and ends `degraded` with the reason `provider_error`; the report's notes name the source
and step (`provider_error_<source>_<step>`). A refused key, a failed dump, publish or store read,
and any other exception are errors (exit 1).

**A session not published yet.** Massive answers HTTP 403 for both a refused request and a
session it has not published yet; only the message tells them apart. A 403 on the grouped prices
call whose message is "Attempted to request today's data before end of day", for a session that
is still Massive's current trade date (since 23/5 trading, 2026-12-06: from 21:00 ET the evening
before to 20:00 ET; the New York date, the next day from 21:00 ET), ends the run `degraded` with
the reason `session_not_published` and the note `massive_not_published_<session>`; the session
has no price, so the next run asks it again. Any other 401 or 403 stays an error. With the
default schedule and delay the session is asked after 22:00 ET, when its trade date is over: a
403 there, even this one (Massive later than usual), stays an error.

**Index members from Wikipedia.** With `MOF_DAILY_COMPOSITIONS=wikipedia` (off by default: it
calls a third party under your contact) a first step reads the members of the S&P 500 and the
Nasdaq-100, lands and publishes them before the night takes its clock, then links them to
instruments again after the night's map: a member that enters today is judged tonight. See "Index
compositions from Wikipedia", which also says what the report and the notification show. The job
refuses to start, before any request, when `MOF_WIKIPEDIA_USER_AGENT` is missing, when
`MOF_DAILY_SNAPSHOT_PRECEDENCE` is set without `wikipedia`, or when `MOF_DAILY_VERDICT_INDICES` has
neither index; `daily --check` says the same.

**Price repairs are checked every night.** A source that sends a repaired day again puts its wrong
value back over the repair (see "Repairing a stored price"). At the end of each run every repair the
store's ledger holds is compared with the store, as `repair verify` does. There is nothing to set:
the job reads the copy `repair apply --write` left in `MOF_MARKET_REPORTS` (`runs/<run id>/repair.csv`:
apply repairs with the daily job's own reports directory, and keep these copies). The run ends
`degraded`, each night until it is settled, with the reason
- `repair_overwritten`: some repaired values are no longer in the store. Look at what the source sent;
  to put the values back, draft and apply a new repair: it takes the place of the first;
- `repair_unread`: the copy of an applied repair is absent, unreadable or not of the number of rows the
  ledger gives, so nothing is known of it;
- `repair_check_failed`: the check itself failed.

A repair is named by the first eight characters of its file's hash; symbols and values are never
shown. A repair drafted, or landed and not published yet, is not looked at. A value that a later repair
of the same field replaced is judged by the later one only. No repair in the store: nothing to check.
The dry run checks them too. Its line and the report's steps say how many repairs were checked:
`repairs: ok checked=26 ...`, or `repairs: none checked=0 ...` when the ledger holds none.

**When the source's later value is the right one**, nothing settles it today: a new repair of that value
is refused, since it changes nothing in the store, and the run stays `degraded` every night. A command
to accept the value is planned.

**First watched night.** A member lacking a price before the junction (the export's last session
to the daily source's first) may make the first dry run show `session_not_published` cells and
the first `--write` ask Massive for a few earlier sessions; this resolves itself.

A dry run (no `--write`) prints one summary line (the plan and the verdict on what is stored) and
writes nothing: no report, no notification.

**Parameters.** Every setting is an environment variable with a default; leave a variable unset
to take the default (a variable set but empty is an error for those that have one).

| Variable | Default | Rule | Meaning |
|---|---|---|---|
| `MOF_DAILY_PUBLICATION_DELAY_MIN` | `360` | integer minutes >= 0 | Minutes after a session's close before the job treats the provider as having published it (360: a 16:00 ET close is due at 22:00 ET, after the Massive free plan publishes it: by about 20:20 ET since the 23/5 extended hours, probe 2026-12-11). |
| `MOF_DAILY_PUBLICATION_GRACE_SESSIONS` | `1` | integer >= 0 | Latest sessions whose missing prices are tolerated as not yet published rather than a gap. |
| `MOF_DAILY_MAX_CATCHUP_SESSIONS` | `20` | integer >= 1 | Most sessions one run catches up after a missed run. |
| `MOF_DAILY_ACTIONS_LOOKBACK_DAYS` | `10` | integer >= 0 | Days back the corporate-actions fetch re-reads, to pick up corrections. |
| `MOF_DAILY_ACTIONS_LOOKAHEAD_DAYS` | `30` | integer >= 0 | Days ahead the corporate-actions fetch reads (announced events). |
| `MOF_DAILY_SYMBOLS_MAX_AGE_DAYS` | `7` | integer >= 1 | Age in days after which the provider symbol lists are fetched again. |
| `MOF_DAILY_OPENFIGI_MAX_JOBS` | `100` | integer >= 0 | Most OpenFIGI jobs one run may spend on mapping (0 disables the lookup). |
| `MOF_DAILY_MAX_BATCH_ROWS` | `500000` | integer >= 1 | Most rows in one landed batch; larger builds are split. |
| `MOF_DAILY_GAP_RETRY_SESSIONS` | `10` | integer >= 0 | Sessions back in which a price gap is fetched again. |
| `MOF_DAILY_TIINGO_MAX_SYMBOLS` | `25` | integer >= 0 | Most Tiingo per-symbol fetches in one run (0 disables). |
| `MOF_DAILY_TIINGO_MONTHLY_RESERVE` | `100` | integer in 0..500 | Tiingo monthly quota kept unspent (0..500). |
| `MOF_DAILY_VERDICT_UNIVERSE` | `indices,catalog` | comma-separated parts of indices, catalog (or all_mapped alone) | Universe of the coverage verdict: index members (`indices`), the members of the published ETF catalogues (`catalog`), or every mapped instrument (`all_mapped`, alone). |
| `MOF_DAILY_VERDICT_CATALOGS` | `mof_etf_v1` | space-separated, non-empty | Catalogue codes judged when the universe has `catalog`. A catalogue that resolves to no member on a checked session degrades the night (`catalog_empty`). |
| `MOF_DAILY_VOLUME_JUNCTION_MAX_RATIO` | `3.0` | finite number > 0 | A member's volume may change basis between two sessions (`volume_basis`); beyond this ratio either way the night degrades (`volume_basis_junction`). |
| `MOF_DAILY_VERDICT_INDICES` | `SPX NDX` | space-separated, non-empty | Index codes judged when the universe is `indices` (space-separated). |
| `MOF_DAILY_PRICE_PRECEDENCE` | empty | space-separated source codes | Price source order, first wins. Empty: derived from the declarations (file sources, then adapters in `MOF_MARKET_ADAPTERS` order). |
| `MOF_DAILY_SNAPSHOT_PRECEDENCE` | empty | space-separated source codes | Index-snapshot source order. Empty: derived from the declarations. |
| `MOF_DAILY_MAX_SNAPSHOT_AGE_DAYS` | `35` | integer in 1..44 (below the recipe's 45) | Oldest membership snapshot the run accepts, in 1..44 (the recipe's own limit is 45). |
| `MOF_DAILY_JUMP_THRESHOLD` | `0.5` | finite number > 0 | Relative close-to-close move above which a price is flagged as a jump. |
| `MOF_DAILY_JUNCTION_MAX_GAP` | `0.25` | finite number > 0 | Largest relative gap tolerated where two sources' series are joined. |
| `MOF_DAILY_PUBLISH_LOCK_RETRIES` | `6` | integer >= 0 | Times the publish step retries when the publisher lock is held. |
| `MOF_DAILY_PUBLISH_LOCK_WAIT_S` | `300` | finite number > 0 | Seconds between those retries. |
| `MOF_DAILY_DUMP_RETENTION_DAYS` | `30` | integer >= 1 | Days the catalogue dumps are kept. |
| `MOF_DAILY_NTFY_MAX_NAMES` | `5` | integer >= 0 | Most names listed in a notification (0: counts only). |
| `MOF_DAILY_COMPOSITIONS` | `off` | off or wikipedia | `wikipedia`: each night reads the members of the checked indices that Wikipedia gives (`SPX`, `NDX`). |
| `MOF_COMPOSITIONS_SINCE` | `2015-01-01` | a date, YYYY-MM-DD | First date of the first build of an index; of no effect once the store holds one (`compositions --rebuild` starts again). Next to an export of your own: the first session after its newest composition. |
| `MOF_COMPOSITIONS_LAG_SESSIONS` | `5` | integer >= 0 | Sessions the list of members may take to show a dated change, its own day included. |
| `MOF_COMPOSITIONS_CONFLICT_SESSIONS` | `5` | integer >= 0 | A conflict between the two pages of an index that lasts more sessions than this degrades the night (`composition_conflict`). |
| `MOF_COMPOSITIONS_REFRESH_DAYS` | `7` | integer in 1..30 | Days without a change after which the same members are dated again, when both pages were read. |
| `MOF_COMPOSITIONS_CORRECTIONS` | unset | path | Your own reviewed corrections, added to those of the package. |
| `MOF_MARKET_EXCEPTIONS` | unset | path | Reviewed exceptions file (below). Unset: no exceptions. The NAS recipe sets it. |
| `NTFY_URL` | unset | text | Notification endpoint, treated as a secret and never printed. Unset: no notification (`daily --check` prints a note). The NAS recipe sets it. |

The precedence variables list source codes, such as `private_history massive tiingo`. Source
codes are those of your declarations; a deployment sets them explicitly.

**Exceptions file.** A private CSV, only read by the job, that explains a missing price of an
index member. Columns, in order: `instrument_id`, `session_from`, `session_to`, `reason` (one of
`halted`, `delisted`, `acquired`, `not_traded`, `provider_missing`, `other`), `evidence`,
`verified_by`, `verified_at`, `recheck_by`. Dates are ISO (`YYYY-MM-DD`). A malformed file is an
error that lists each problem by row and column, never the cell content.

**Report.** Each `--write` run writes `daily-<run_id>-report.json` (complete) and `daily-<run_id>-report.md`
(short summary) into `MOF_MARKET_REPORTS`. They hold no private token. The JSON holds the
outcome and reasons; `counts` (cells per class) and `counts_by_session` (session -> class ->
cells); the `gaps` (non-ok cells: instrument id, session, class, public ticker); the `issues`
(quality issues on member cells: instrument id, session, issue, ticker); `members_unresolved`
(member symbols of the checked snapshots that map to no instrument, counted per checked session:
degrading, reason `members_unresolved`); `calls` (fetches per provider, i.e. archived fetch
results, plus `openfigi_jobs`, the OpenFIGI jobs sent; the map step line shows the same sent
count as `openfigi_jobs` and the jobs offered as `openfigi_offered`); the publish counts (with
`dropped_enrichments` when there are any: re-emitted rows whose `volume_exact` the store kept
NULL over a published row; in the JSON report only, not degrading), the compositions, the precedence, the fallback plan, the notes, the step lines, `run` (wall-clock
`seconds` and the process's `peak_rss_mib`), `composition_status` and `composition_changes`
(per index, empty while `MOF_DAILY_COMPOSITIONS` is `off`), and `repairs` (how many price repairs were
`checked`; `overwritten`, repair -> values no longer in the store; `unread`; and, only when the check
itself failed, `failed`, the error's type: the counts say nothing then).

**Notification.** With `--write`, a short message goes to `NTFY_URL` after each run with its status and counts,
naming at most `MOF_DAILY_NTFY_MAX_NAMES` instruments: the tickers of `missing` and `unmapped`
cells, and only those when there are any, else those of the other non-ok cells. Price repairs in
trouble come on their own lines below, with "other problems tonight: none" or "yes": an alarm that
comes back every night does not hide a new one. A failure
outside the run's own report (the configuration, the job lock unavailable, the report not
written) sends a best-effort urgent message naming the error type only.

**Deployment.** The container image and a NAS recipe (compose file, `.env.example`, schedule) are
under `deploy/nas/`; see its README. The image runs `market-data daily --write` on
`DAILY_CRON`, default `30 4 * * 2-6` with `TZ=Europe/Paris` (04:30 Tuesday to Saturday, after
each US session is published). `OPENFIGI_API_KEY` is optional in the CLI (the NAS recipe requires it).

## Index compositions from Wikipedia

`market-data compositions` gives the members of the S&P 500 (`SPX`) and the Nasdaq-100 (`NDX`) at
any date since 2015, and keeps them up to date, without any private export:

```
export MOF_WIKIPEDIA_USER_AGENT="my-market-store/1.0 (jane@example.org)"
market-data compositions            # dry run: names the pages, computes on those archived so far
market-data compositions --write    # four requests, one at a time
open-data-store publish
```

Run it after `map`: it links each index symbol to an instrument through your Massive mapping. The
nightly job does the same by itself with `MOF_DAILY_COMPOSITIONS=wikipedia`. It writes
`index_snapshots`, `index_changes` and `wikipedia:<symbol>` rows of `instrument_identifiers`, all
under the source `wikipedia`; the store must have approved `index_snapshots:1` and
`index_changes:1`. `--write` is refused while a batch of these tables waits in the landing. Every
page read is kept in the raw archive (`wikipedia/`, some 1.4 MB a night for the two indices, about
0.5 GB a year), with the times of the runs; the dates of knowledge depend on them: do not prune it.
A page that was moved is followed to its new title.

**How it decides.** An index has two pages: its dated changes say when, its list of today's
members checks the result. The first run walks back from the list to `MOF_COMPOSITIONS_SINCE`; the
next ones only move forward. Two pages that disagree are never settled in silence:

| Status | Meaning | Lands |
|---|---|---|
| `good` | The two pages agree. | what is new |
| `list_late`, `list_early` | The list does not show a change of the last sessions yet, or shows one announced for the coming days. | what is new |
| `renamed` | One symbol out, one in, the same company (its CIK; without one, the same instrument in your mapping). | the rename, dated on the last session |
| `unavailable` | A page was refused, or cannot be read tonight. The archived one is used: a change announced there still applies on its day. The compositions are not refreshed, so that they grow old if it lasts. | a change that is due |
| `conflict`, `refused` | The pages disagree (`refused`: on many symbols, or a page is cut short). | nothing for this index |
| `error` | No usable page at all yet. | nothing for this index |

The command exits 3 on the last three, and refuses to write (exit 1, before any request) when the
store has not approved the two contracts. In the nightly job they are notes of the report
(`wikipedia_unavailable`, `wikipedia_page_unusable`, `composition_conflict`) and the last good
composition stays; the night degrades only when a conflict lasts more than
`MOF_COMPOSITIONS_CONFLICT_SESSIONS` sessions, or by the usual guard when the newest composition,
of any source, is more than `MOF_DAILY_MAX_SNAPSHOT_AGE_DAYS` days old. A failure of the step that
nobody expected never stops the night either: prices are fetched and judged on the compositions
published so far, and the night is `degraded` with the reason `composition_error`. The notification
says when a page cannot be used (`SPX page unusable`), and names the changes of the day, on `ok`
nights too: `SPX +LNG +ROIV -ARE -MOS` (all of them; `MOF_DAILY_NTFY_MAX_NAMES=0` leaves their
number only). An entry or exit that a night moves to another date or takes back is said as well
(`SPX withdrawn +XYZ 2026-12-18`, note `composition_withdrawn_SPX_1`).

**A conflict that stays.** The run's `compositions.json`, in its directory under
`MOF_MARKET_REPORTS/runs/`, names what differs. Wikipedia usually corrects itself in a day or two.
Otherwise:

- a fact that the pages lack or have wrong: a row in the file of `MOF_COMPOSITIONS_CORRECTIONS`
  (`index_code,effective,action,symbol,new_symbol,reference`; `action`: `add`, `remove`, `rename`,
  `ignore_add`, `ignore_remove`; a public reference is required). A ticker change of a member of both
  indices needs a row for each. A wrong date needs two: the right one, and an `ignore_*` on the
  page's, which would else read as the ticker passing to another company that day;
- a change dated just before the first build, which the page did not have yet that day (it shows
  as `set_aside`): `market-data compositions --rebuild --write` walks back again. What differs is
  restated with today's date of knowledge.

**A history cut short.** A first build lands its newest dates first: killed on its way, it leaves a store
that goes on from there without its past. Each later run then says so, without degrading:
`history_cut_short=SPX(--rebuild)` on the line, `composition_history_cut_short_SPX_see_rebuild` in the
notes of the night's report. So it does when `MOF_COMPOSITIONS_SINCE` was moved back since. The same
`market-data compositions --rebuild --write` completes the past.

`--rebuild` with the same `--since` changes nothing that is right already. With an earlier
`--since`, the dates it adds are history, known at their own opening: a read as of a past night then
finds compositions that it did not find that night.

**Corrections since 2015.** The page of changes says nothing of a company that changes its ticker:
the S&P 500 of 2016 would hold `META`, which was `FB` then. It also dates some changes on the day of
the notice, or on the session at whose close they happen. The package ships what was found since
2015 (`data/index_compositions/corrections.csv`), each with a public page that gives its date (the
company, an exchange, the SEC or S&P itself): 48 ticker changes; the companies replaced by the one
they merged into (MeadWestvaco, WestRock and Smurfit Westrock; Praxair, Mylan, Paramount); two
tickers that passed to another company inside the index (`CB`, `JCI`); 24 entries and exits dated
one to three sessions off (`OKTA` and `KVUE`: 4 November 2026). With them the list contradicts none
of the changes since 2015, on the S&P 500 as on the Nasdaq-100. Three members, `D`, `SRE` and
`TROW`, are dated by the list years after their entry: they are held from the start, as they were.
As a check, the S&P 500 of the end of September 2015, 2019 and 2022 was compared with the holdings
that an index fund filed with the SEC: the same companies, two of 2022 apart that entered on the
next session. Corrections that arrive with a new version, for a past the store holds already, do not
apply by themselves: an S&P 500 history built before these ones is in `conflict` at every run (exit
3, nothing landed) until `market-data compositions --rebuild --write`.

**Your own compositions come first.** File sources precede `wikipedia` in the derived precedence,
date by date: your composition holds on its own date and until Wikipedia's next one. Set
`MOF_COMPOSITIONS_SINCE` to the first session after your newest one and nothing you loaded is ever
replaced; an export loaded later wins on its dates. The report notes how many instruments differ
between the newest file composition and Wikipedia's (`composition_differs_SPX_3`; no note: none).

**Against an export of your own.** `market-data compositions --compare` takes every composition of your
file sources since 2015 (`--since` for another date), however late Wikipedia's begin in your store,
and prints for each index and year how many members differ from Wikipedia's of the same date:

```
  SPX 2016: 12 compared, differing members: median 0, most 2; 150 at most paired by ticker
```

It asks Wikipedia nothing and lands nothing: before the first composition the store holds, it walks
back from the archived pages (run `compositions --write` or a night first). Members are compared by
instrument, and one replaced by another counts twice, once on each side; a member of your file
without instrument counts once, and the line says how many there were. A company that left before
the first prices of your daily source has no instrument on Wikipedia's side: it is paired with the
member of your file that had its last ticker, and the line says how many were (the most in one
composition). `--write` keeps the counts in the run's `summary.json` and the names in its private
`comparison.json`. Two are false on each date before a merger: ACE bought Chubb and took its name
and ticker (`CB`, January 2016), Tyco those of Johnson Controls (`JCI`, September 2016), and your
file knows both companies by that ticker. A difference is for you to read, not a failure; the exit
code is 3 when nothing could be compared, or when the two pages of an index disagree.

**What it does not say**

- *Dates of knowledge.* The rebuilt history assumes that each change was public before the opening
  of its day, as index providers announce them; it is not what Wikipedia displayed at the time.
  After the first build, a change is known at that opening only when the page had it before and the
  run is the first since; anything read late, held up by a conflict, corrected or refreshed is known
  at the time of its run, so that what a past run read never changes. When the archive has lost
  the page of the first build, `--rebuild` treats as history only what is older than the first date
  already published.
- *Survivors.* A member that left the index before your first prices has no instrument: it is listed
  and counted, but the readers give the members with an instrument only. A backtest on those holds,
  in the past, the companies that were still members when your prices begin, and none of those that
  were bought, shrank or went bankrupt: its results are too good, the more so the further back it
  goes. In a store whose prices begin in January 2024, 175 of the 534 members of the S&P 500 in 2015
  have no instrument, 93 of 538 in 2019, 15 of 522 in 2023, none since. Each run counts yours by
  index and year (`members_by_year` in its `compositions.json`, which also names them, and `by_year`
  in the `summary.json` of the command; the total is `unresolved_members` on the line): begin a
  backtest in a year where that number is near zero, or load the prices of the members that left.
- *Weights*: none (`weight` is null). Other indices: none.
- A row missing from the page of changes. The S&P 500 list dates its members' entries, which shows
  most of them; the Nasdaq-100 list has no dates. A ticker that was renamed stays under its new
  name in the past until a correction says when. Six past members of the Nasdaq-100 have a later one
  on its page, not corrected yet: `FI` (`FISV` then), `NLOK` (`SYMC`), `QRTEA` (`QVCA`), `TCOM`
  (`CTRP`), `WTW` (`WLTW`), and `AVGO` for the old Broadcom (`BRCM`), so that Avago is missing from
  11 November 2015 to 31 January 2016.
- A date a session or two off. The entries that the S&P 500 list dates were checked against the page,
  and the differences settled by the index provider's notices; an exit, or the entry of a member that
  has left since, was checked for part of 2015 and 2016 only.

**Parameters.** The settings above are those of the job (`MOF_COMPOSITIONS_*`, also read by the
command, the conflict limit apart). The others are constants of `market_data.compositions`, each
with the measure behind it (S&P 500 pages of 2026-12-21, changes since 2015):

| Constant | Value | Why |
|---|---|---|
| `timeline.TRUST_SESSIONS` | 11 sessions | How far from now a page row is believed without a review, before and after: the longest usual notice (S&P 500 quarterly changes, announced on a Friday evening for the Monday two weeks later). A wrong year looks the same beyond. |
| `timeline.MAX_UNDATED` | 4 % | First build refused when the page lacks more of the entries that the list dates: 1.6 % measured, 3.7 % without the corrections; at least 6.3 % with any one year of rows removed. |
| `timeline.MAX_CONTRADICTIONS` | 3 % (`SPX`), 0.5 % (`NDX`) | First build refused when the list contradicts more of the changes: none measured for the S&P 500 (1.3 % without the corrections) nor for the Nasdaq-100 (0 of 257), whose list has no dates: with the rows of any one year since 2016 removed, 0.8 % at least. A page that lacks the rows of its first year only is not seen. |
| `timeline.advance(max_unexplained=)` | 3 symbols | More symbols unexplained than this: `refused` instead of `conflict`. |
| `step.FILL_DAYS` | 30 days | The same members are dated again between two changes further apart: readers close a composition after 45 days, and 21 gaps are longer (91 days at most). |
| `step.REPLAY_DAYS` | 45 days | How far back a conflict is followed in the archive: the readers' own limit. |
| `pages.INDEX_PAGES` | 495 to 505 companies, 97 to 106 symbols | Size of the lists of `SPX` and `NDX`; outside, the page is not used. |
| `pages.MAX_TRIES`, `BACKOFF_S`, `MAX_WAIT_S` | 3 tries, 5 s then doubled, 120 s | Per page, unless Wikipedia's `Retry-After` says otherwise; a longer wait is not waited out. |

A first date in 2010 or before is refused as long as `MAX_UNDATED` is not raised: the pages are too
thin there.

**Licence.** The compositions derive from Wikipedia, by its contributors, under
[CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). If you show or republish them, credit
"Wikipedia contributors" with a link to the pages ([List of S&P 500
companies](https://en.wikipedia.org/wiki/List_of_S%26P_500_companies), [Historical components of the
S&P 500](https://en.wikipedia.org/wiki/Historical_components_of_the_S%26P_500), [List of NASDAQ-100
companies](https://en.wikipedia.org/wiki/List_of_NASDAQ-100_companies), [Historical components of the
Nasdaq-100](https://en.wikipedia.org/wiki/Historical_components_of_the_Nasdaq-100); each run's
`compositions.json` has the revisions), say that you changed them, and share the result under the same
licence. The code stays MIT.

## ETF catalogue (`profiles`)

`mof_etf_v1` (package data `data/etf_catalog/mof_etf_v1.csv`) is a public benchmark catalogue of
120 US-listed ETFs: US-listed, major issuer, inception before 2017 (XLC excepted), no leveraged,
inverse or volatility product, no ETN; per exposure the leader plus one or two equivalents from
other issuers. The file holds public facts only (ticker, composite FIGI, exposure group, asset
class, region, legal form, issuer, index tracked, futures-based), never a price.

- **Selection bias, stated plainly.** The catalogue is chosen after the fact (2026-12-20): it
  holds ETFs that exist and grew large. Each ETF enters the universe at its first price, never
  earlier, but a backtest over the catalogue still carries this selection; state it with the
  results.
- **Find one in ordinary words**, no store and no key needed:

  ```python
  from market_data.etf_catalog import search_catalog

  [e.ticker for e in search_catalog("long US Treasuries")]  # ['TLT', 'VGLT']
  ```

  Every word of the query must be a word of the ETF's description, ticker, issuer, index or class;
  what it leaves out ("ex US") does not count. The descriptions are in
  `data/etf_catalog/exposure_groups.csv`. `market_data.api.price_spans(["TLT"], store=store)` says
  which sources of a store hold its prices, and from when.
- **`benchmark_name` is the index the ETF tracks today**; past index changes are not recorded
  (blank when not verified).
- `market-data profiles [--write]` checks each entry against public sources and lands
  `instrument_profiles`, `catalog_members` and the SEC identifiers (`sec_series_id`,
  `sec_class_id`, `lei`): an open-end fund against its latest SEC N-CEN filing (an ETF, not
  multi-inverse, not leveraged under rule 18f-4(c)(2)); a UIT by the UIT section of its N-CEN; a
  grantor trust or commodity pool by its 10-K filings; every entry by OpenFIGI's `ETP` type.
  One failing entry stops the step (exit 1, nothing landed, `conflicts.parquet` in the run
  directory). SEC responses are archived under the raw archive's `sec/` before parsing; at most
  10 requests a second; `MOF_SEC_USER_AGENT` is required.
- **Default availability: a close is usable from the next session.** Prices keep `known_at` =
  the session close; a strategy that reads a close acts at the next session unless it declares
  otherwise. Volumes carry `volume_basis`: Massive counts a 23-hour day from 2026-12-07
  (`extended_23h`), unknown before; a history file states its own (manifest `volume_basis`).
  Volumes of two bases do not compare: lag volume features at a change.
- **Exact volumes (open-data-store `prices` 1.2.0).** Next to the whole-share `volume`
  (`MOF_MARKET_VOLUME_ROUNDING`), each row carries `volume_exact`, the volume as the source sent
  it (fractional shares kept; a history file's whole shares; null without a volume, for a
  negative export volume, or for a negative or non-finite value an adapter states). It rides with
  the row it came with: decimals alone never make a correction row or a duplicate conflict. An
  adapter's `parse` may leave the raw `volume_exact` column out (nulls), but should not start filling it later for payloads already published on a store
  first approved at 1.2.0: the same rows with a value over a published NULL are refused there
  (`conflicting_republish`). "The row it came with" is the first sighting in the raw archive's
  order, so the archive must only grow forward in time: a fetch stamped earlier than one already
  built, or a kept-out rule relaxed for payloads already published, can change it, which the store
  refuses as a `conflicting_republish`. The whole `prices` batch it is in is then quarantined
  and the night ends in error, every night the session is rebuilt (the night's new sessions
  included). Way out: put the rule back as it was, or move the earlier-stamped fetch out of the
  archive (both of its files, `<stamp>-<sha12>.bin` and `.json`), so the first sighting is the
  published one again; not if part of a split batch was already published from that fetch.

## History-file format

The door for anyone with their own data: a directory loaded by `load-history`
(`market_data.adapters.file`). Tables are Parquet (preferred) or CSV (UTF-8, comma separator,
header line), possibly split into parts (`prices_daily_part001.parquet`); dates `YYYY-MM-DD`;
`.` as decimal separator; empty means unknown (never `-`, `N/A` or `#N/A`, which are refused).
Prices must be **raw, unadjusted**.

| File | Columns | Required |
|---|---|---|
| `manifest.json` or `manifest.csv` (`key,value`) | `export_time` (ISO 8601 with offset), `adjustment` (must be `none`), `dates_timezone` (must be `exchange`), `dividends` (`gross` or `net`), `source_description`; optional `fields`, `notes`, `per_share_basis_default` (`old_share` or `new_share`: the basis of a cash amount whose row leaves `per_share_basis` empty), `volume_basis` (`regular_session` or `extended_23h`: what the export's volumes cover; empty: unknown) | yes, every key but the optional ones |
| `securities` (one row per `member_id`) | `member_id`, `name`, `figi`, `composite_figi`, `share_class_figi`, `isin`, `country`, `exchange_code`, `security_type`, `price_currency`, `status`, `delisting_date`, `delisting_reason`, `last_ticker` | yes; `member_id`, `name` (the rest best effort) |
| `index_snapshots` | `date`, `index`, `member_id`, `weight` | `date`, `index`, `member_id` |
| `prices_daily` | `member_id`, `date`, `close`, `volume`, `currency`, optional `open`, `high`, `low` | `member_id`, `date`, `close`, `volume` (values may be empty), `currency`; for every member over its whole listed life |
| `corporate_actions` | `member_id`, `action_type`, `source_action_type`, `announce_date`, `ex_date`, `record_date`, `pay_date`, `amount`, `currency`, `ratio_old`, `ratio_new`, `spinoff_member_id`, optional `per_share_basis` (`old_share` or `new_share`: is a cash amount per share before or after a split on the same ex-date) | optional file; `member_id`, `source_action_type`, `ex_date` |
| `total_return_index` | `member_id`, `date`, `tr_index` | optional file (a vendor control series) |

At least one of `index_snapshots` and `prices_daily` is required. An exchange code (from
`securities.exchange_code`, else the second word of `member_id`) picks the calendar of a member;
US codes map to XNYS by default. A cash action the total-return recipe could never apply (no
`currency`, or no `per_share_basis` on the ex-date of a split or stock dividend of the same
member) is still loaded but counted, and degrades the run (`unusable_cash_actions`). The loader replaces every `member_id` by an opaque token
(`MOF_MARKET_TOKEN_SALT`) in every dated row, and refuses a malformed file with a list of every
problem (file, column, row; never a cell's content).

## Acceptance computations

`market_data.acceptance` holds pure functions over the store recipes' outputs
(`membership_intervals` of one index, `total_return`, `sessions`), to check a backtest universe on
your data. None of them reports a clean result on missing evidence:

- `equal_weight_index(intervals, tr, sessions, rebalance="quarterly", company_groups=...)`: an
  equal-weight index (per company when `company_groups` [instrument_id, company_id] groups share
  lines), rebalanced monthly or quarterly (`rebalance_months`, default January, April, July,
  October) on membership as known at each date. Members leaving between rebalances are sold at
  their last total-return level; `exit_proceeds` keeps the proceeds in cash (default) or
  reinvests them pro rata. A member with no usable level at a rebalance (none yet, or older than
  `max_stale_sessions`) is skipped and counted (`on_missing="skip"`, default) or refused
  (`"raise"`). The result holds `levels` and one `rebalances` row per date (members, bought,
  skipped, stale, carried). `annual_fee` for an ETF comparison.
- `truncation_check(build_fn, as_of)`: your `build_fn(as_of, truncate=...)` builds the series
  twice, once after removing every fact known after `as_of` from its inputs (`truncate=True`) and
  once from everything available now; the check lists the sessions up to `as_of` that differ
  (empty: no look-ahead). It proves only what your `build_fn` does: one that ignores `truncate`
  always passes. Take `as_of` at or after a session close; comparing no session raises.
- `compare_series(a, b, tolerance=...)`: our series vs a vendor's (maximum difference, sessions
  over tolerance, annualised tracking difference); it does not pass on fewer than `min_sessions`
  (default 2) common sessions, and says why in `reason`.
- `survivors_only_delta(...)`: the same index on today's members only, and the annualised return
  that bias would add. The point-in-time index raises on a member without total return
  (`full_on_missing="raise"`, default: skipping a dead name would hide the bias measured); the
  survivors index skips (`survivors_on_missing="skip"`); both skipped counts are returned.

Their docstrings state every rule and parameter.

## Adapters

What `--source` and `load-history` read:

| Adapter | What | Command |
|---|---|---|
| `massive` | Massive (formerly Polygon.io) daily US prices, dividends, splits, tickers; free Stocks Basic plan, 5 requests a minute, 2 years of history | `fetch` / `build --source massive` |
| `tiingo` | Tiingo end-of-day prices with dividends and splits, per symbol; free plan (50 requests an hour, 1,000 a day, 500 symbols a month) | `fetch` / `build --source tiingo` |
| history file | the format above (source code: your manifest's `source_code`) | `load-history` |

Quotas are respected, never worked around: requests are spaced, retries are bounded, and a limit
may be set lower, never higher.

Sources this package registers (licence, terms, flags) under the `open_data_store.sources`
entry point: see Licences. A history file's source is declared by its own manifest, not here.

### Writing an adapter in your own package

Implement the `market_data.adapters.base.Adapter` protocol (`source_code`, `info`, `fetch`,
`parse`), register a `SourceInfo` for your source under the `open_data_store.sources` entry
point, and declare the adapter under the `market_data.adapters` entry point (name = source code,
value = a zero-argument callable returning the adapter). Then add its code to
`MOF_MARKET_ADAPTERS`.

Optional class attribute `corroborates_delisting` (default `False` when absent): set it to
`True` only when your source's mapping windows end at an export date, as the history file's do
(a dead member's last price ends its window, the export date ends its fetch-log row). The
coverage then reads an `ok`/`empty` fetch past a symbol's last window as a corroborated delisting
(`quality.fetch_coverage` rule 6, its `corroborating_sources`; `pipeline.corroborating_codes`
reads the attribute, `pipeline.store_coverage` takes the codes). A live provider keeps `False`
(Massive and Tiingo do): one empty answer for the next session (a halt, a late publication) or a
renamed ticker is not a delisting.

```toml
[project.entry-points."market_data.adapters"]
my_source = "my_package.adapter:make_adapter"

[project.entry-points."open_data_store.sources"]
my_package = "my_package.sources:sources"
```

### Compliance checklist (adapters merged in this repo)

- Link to the source's terms
- Official or documented endpoint
- Quota respected (rate limiter, backoff)
- Licence declared in the source registry
- No header or browser spoofing
- Terms flags (`redistribution`, `public_display`, `ml_training`) filled in from the terms

Anything else lives in your own package, under your responsibility.

## Your own data

A history file (format above) is declared by its `manifest.json` (or `manifest.csv`). Besides
the keys listed there, it names its source:

| Key | Meaning |
|---|---|
| `source_code` | required: the code your rows carry (lowercase letters, digits, `_`) |
| `licence` | required: a short text, e.g. the name of your agreement |
| `terms_url` | optional: link to the terms |
| `attribution` | optional: text to credit when you share |
| `redistribution`, `public_display`, `ml_training` | optional flags: `true`/`yes`/`1`, `false`/`no`/`0` (in `manifest.json` also a JSON `true`/`false`), or empty (not stated) |

A minimal synthetic `manifest.json`:

```json
{
  "export_time": "2026-11-01T00:00:00+00:00",
  "adjustment": "none",
  "dates_timezone": "exchange",
  "dividends": "gross",
  "source_description": "Synthetic example export",
  "source_code": "my_export",
  "licence": "My own research licence",
  "terms_url": "https://example.com/terms",
  "attribution": "",
  "redistribution": "false",
  "public_display": "false",
  "ml_training": "no"
}
```

Every landing writes a `sources` batch declaring the sources of its rows, and no row of a market
contract lands without its source declared. To declare without loading anything:

```
market-data declare --from-manifest /private/exports/2026-11 --write
market-data declare --installed massive tiingo --write
```

`--installed` takes codes that installed packages register (the `open_data_store.sources` entry
point); both are dry runs without `--write` (a dry run reads the store when it is configured
and says which declarations would land and which are already published). On an existing store,
follow "Upgrading an existing store" below before the next `map`, `report`, `build` or read.

**Precedence.** No reader filters by source. Where several sources hold one instrument, the first
source with a row wins per session: by default file sources (your history files) first, then the
adapters in `MOF_MARKET_ADAPTERS` order, unlisted sources last. Two unlisted file sources on one
instrument raise `AmbiguousSourceError`: pass `precedence=[...]` to `market_data.api.prices`
or `--precedence` to the CLI steps that take it (the MCP server reads the same order from its
`MOF_MARKET_PRECEDENCE` setting) to say which wins, or `source=` to keep one. The declarations
behind that default order are read as they stand now, whatever `as_of`: a reproducible as-of
backtest passes an explicit `precedence`.

**Corporate actions across sources.** `prices(..., adjust="total_return")` takes
`actions_from`: with `"winning_source"` (the default) a source's corporate actions count only on
the sessions where its prices win (conventions differ across sources), and every session where
an action of another source was dropped carries the flag `action_of_other_source_dropped` in
`flags`. A price-only history winning over a provider then shows the provider's split as a
flagged drop, not a silent one. `actions_from="any"` counts every action of the instrument's
series, resolved per ex-date in the same precedence (the previous behaviour).

## Licences

Every source declares three descriptive flags: `redistribution`, `public_display`,
`ml_training` (`true`, `false`, or not stated). They are information for you and for
open-data-store's licence report. They are **never enforced**: no code path drops, hides or
refuses a row because of a flag, and a deployment serves what it holds. Checking each provider's
current terms, and what you may do with the data (share, publish, train on it), is your
responsibility. The code in this repository is MIT licensed; the data you fetch is not.

Sources this package registers:

| Source | Licence | Redistribution | Public display | ML training |
|---|---|---|---|---|
| `massive` | Massive terms of service, personal use | no | no | no |
| `tiingo` | Tiingo terms of service, personal use | no | no | no |
| `openfigi` | OpenFIGI terms of service (attribution: OpenFIGI) | yes | yes | not stated |
| `sec` | SEC EDGAR public data (attribution: SEC EDGAR) | yes | yes | not stated |
| `wikipedia` | CC BY-SA 4.0 (attribution: Wikipedia contributors; share-alike) | yes | yes | not stated |
| `manual` | your reviewed manual mapping (origin `operator`) | not stated | not stated | not stated |

## Upgrading (breaking changes)

- `FileHistory` no longer takes a source code: the manifest names it (`source_code`).
- Manifest keys `source_code` and `licence` are now required (see Your own data).
- `build_mapping` and `link_issuers` have new signatures: the source codes come from the
  declarations, not from a fixed constant.
- `prices(..., allowed_restricted=...)` is removed, and so is `RestrictedSourceError`.
- CLI `--allowed-restricted` is removed (`report`).
- `HISTORY_SOURCE` is removed: no source name is special in library code.
- A source's corporate actions follow the sessions where its prices win
  (`actions_from="winning_source"`; `actions_from="any"` keeps the previous behaviour, see
  Precedence).
- `map`, `report --index` and `pipeline.store_coverage` refuse a store holding rows of a source
  code nobody declares (`UndeclaredSourceError`); readers (`prices`) still read such rows.

### From 0.2.0 to 0.3.0

0.3.0 needs open-data-store 0.6.0, whose `prices` contract is 1.2.0. A publisher quarantines a
batch written under another version, so this package (or its image) and the store move in one step.

1. Stop the daily job. Publish `landing/` with the store's old version until it is empty, then dump
   the catalogue.
2. Move the store to 0.6.0 and this package to 0.3.0 (image `ghcr.io/myopenfund/market-data:v0.3.0`) together, following open-data-store's
   `docs/MIGRATION.md`, "0.6.0" (it covers a store still at 0.4.x: approve `instrument_profiles:1` and
   `catalog_members:1`).
3. Settings that changed:
   - `MOF_DAILY_VERDICT_UNIVERSE` now defaults to `indices,catalog`. Until `market-data profiles --write`
     has been published, set it to `indices`, or every night is `degraded` (`catalog_empty`,
     `catalog_incomplete`). The daily job does not publish the profiles: `open-data-store publish` does.
   - `DAILY_CRON` defaults to `30 4 * * 2-6` and `MOF_DAILY_PUBLICATION_DELAY_MIN` to `360`. A `.env` that
     sets them is unchanged; one that still runs the job at 03:30, the earlier default, runs before the
     new delay is over and takes each session a night late: move it to 04:30 or later.
   - Keep `MOF_MARKET_VOLUME_ROUNDING` as it was: another rule conflicts with published rows.
4. Exit codes are 0 `ok`, 3 `degraded`, 1 `error` (they were 0, 1 and 2): update what reads them.
5. `market-data daily --check`, then `market-data daily` (a dry run), then start the job.
6. The first run that publishes a new session adds `volume_basis` and `volume_exact` to the published
   table; sessions already stored keep them null. Upgrade the readers that ask for these columns
   after it.

To go back, stop the job, publish `landing/` until it is empty, and put the two old versions back
together (image `v0.2.0`, which refuses `catalog` in `MOF_DAILY_VERDICT_UNIVERSE`). Restore the dump only to undo what was published since.

### Upgrading an existing store

A store written by an earlier release holds rows and no `sources` rows. Before the next `map`,
`report`, `build` or read, approve the `sources` contract, then declare and publish:

1. **The manifest's `source_code` must be exactly the code your published rows already carry.**
   The history file's tokens derive from that code: another code orphans every published row
   and mapping (they would be re-minted under new tokens).
2. **Declare and publish first**, before the next `map`, `report`, `build` or read:

   ```
   market-data declare --from-manifest /private/exports/2026-11 --write
   market-data declare --installed massive openfigi manual --write
   open-data-store publish
   ```

   Until then `map` stops with `UndeclaredSourceError` (dry run included) and sends nothing to
   OpenFIGI.
3. **`--installed` must list every other code that has rows in the store** (labels placed by
   the previous release can sit under `openfigi`, `sec`, `manual` or an adapter's code). List
   them per market table with the reader's role (`lake_reader`):

   ```python
   from open_data_store.reader import Store
   from open_data_store.reader.api import UnknownDataset

   MARKET = ("prices", "corporate_actions", "index_snapshots", "vendor_total_return",
             "instrument_identifiers", "fetch_log")
   with Store.open() as store:  # the reader's environment
       held = set()
       for name in MARKET:
           try:
               published = store.is_published(name)
           except UnknownDataset:  # a contract this store never approved
               continue
           if published:
               sql = f"SELECT DISTINCT source_code FROM lake.facts.{name}_v1"
               held |= {code for (code,) in store.con.cursor().execute(sql).fetchall()}
   print(sorted(held))  # e.g. ['massive', 'manual', 'openfigi', 'my_export']
   ```

   Your manifest declares your own code; pass the others to `--installed` (here
   `massive openfigi manual`).
4. **Check the result**: every code held has a declaration.

   ```python
   from open_data_store.sources import describe_sources

   with Store.open() as store:
       declared = describe_sources(store, present=held)
   assert None not in declared.values(), [c for c, i in declared.items() if i is None]
   ```

Then `map` and `build` run as before: nothing is re-emitted, and a second run lands no new
`sources` vintage.

## What never goes in this repository

- A private export, or anything derived from it: member lists, dead-name lists, their FIGIs,
  manual mapping rows, tokens, mapping reports.
- Run records and reports (`MOF_MARKET_REPORTS`), the raw archive (`MOF_MARKET_ARCHIVE`), store
  data: all on private paths outside any git checkout.
- Keys and the token salt.

Tests use synthetic fixtures only.

## Development

```
python3 -m venv .venv && . .venv/bin/activate && pip install -e ".[dev]"
ruff check src tests && ruff format --check src tests
pytest -q -W error
```

Releases: the `release` workflow publishes to PyPI by trusted publishing (tag `vX.Y.Z`, or Run
workflow with target `pypi` or `testpypi`) once the `pypi` environment's reviewer approves. Its
guard (`scripts/check-no-direct-references.sh`) fails the build while `pyproject.toml` pins a
dependency by git URL, and checks the built wheel's `Requires-Dist` again.
The workflow then creates the tag `vX.Y.Z` and the GitHub Release with the repository secret
`RELEASE_TOKEN`, a fine-grained personal access token with Contents and Workflows read/write on
this repository: the workflow's own token may not create a tag once `main` changed a file under
`.github/workflows/` (an automated GitHub Actions bump, for instance). Without the secret, or when it cannot read
the repository, the run stops before publishing; there is no fallback to the workflow's token. A
tag pushed with that token starts the workflow again; the release writes a mark in the tag
annotation and that second run skips every job. The PyPI upload skips files already there: if
PyPI got the package but the tag is missing, re-run the failed job or run the workflow again; if
the tag exists but the Release is missing, re-run only the failed `github-release` job (a new run
stops at the existing tag).

MIT licensed.
