# Public API

The names below are the public surface of market-data: what other MyOpenFund code and your own
notebooks may import. The list covers three sources:
- the surface myopenfund-mcp uses (`7d04044`, `git grep market_data` over `src/` and `tests/`);
- the notebook API of `market_data.api` (its `__all__`, spec §10);
- the ETF catalogue names of 0.3.0.

The command line, the entry-point groups and the environment names a deployment sets (the NAS
stack in nas-stacks) come after the table.

**Promise.** Each name stays importable at the path below, and keeps accepting the calls listed in
`tests/test_public_api.py`, within 0.x. A name is deprecated in one release before it is removed or
its call changes. Everything else is internal: a module's `__all__` or a name without a leading
underscore does not make it public.

**Guard.** `tests/test_public_api.py` checks that:
- every name of the table imports, and the test's list equals this table;
- each callable still accepts the calls its users make (the number of positional arguments and the
  keyword names, read from their call sites);
- the constants keep their values, the error classes their bases, and the attributes the MCP reads
  (`inputs`, `codes`, `candidates`, `Candidate.describe()`, `max_history_days`, `max_wait_s`) stay;
- the output columns the MCP reads are in the four schemas of `prices`, and `PriceHistory` keeps its
  fields and the exact columns of `HISTORY_PRICES_SCHEMA`, `HISTORY_ACTIONS_SCHEMA` and
  `HISTORY_LEFT_OUT_SCHEMA`;
- the messages the MCP matches stay as they are: driven through `api.prices` with a live adapter
  whose source answers HTTP 403 or 429;
- the commands, the entry-point groups (each target loads) and the environment names below still
  exist, and the image still runs the nightly job.

A refactor that would break a user fails market-data CI. Adding a name to the surface means adding
it to both this table and the test.

| module | name | kind | who uses it, and for what | flag |
|---|---|---|---|---|
| `market_data` | `__version__` | constant | the MCP refuses live Massive prices from an installed release that dates them one session early |  |
| `market_data.api` | `prices` | function | daily prices from the store (`profile="server"`) or a live source (`profile="none"`, `adapter=`): the MCP's `market_prices` tool and notebooks (`prices(instruments, start, end, *, source, adjust, profile, store, api_key, as_of, mic, adapter, precedence, actions_from)`) |  |
| `market_data.api` | `price_history` | function | raw closes with the instant each was known, and the splits and dividends to apply (`price_history(instruments, start, end, *, source, profile, store, api_key, as_of, mic, adapter, precedence, actions_from) -> PriceHistory`): a backtest that rebuilds its own returns |  |
| `market_data.api` | `effective_precedence` | function | the source order of a store read (`effective_precedence(given, present, adapters_order)`) |  |
| `market_data.api` | `price_spans` | function | which sources of a store hold prices of each input, first and last session (`price_spans(instruments, *, store, as_of)`): the MCP's `market_etfs` tool |  |
| `market_data.api` | `PRICE_SPANS_SCHEMA` | constant | the output schema of `price_spans` |  |
| `market_data.api` | `ApiError` | exception | base of the errors below (a `ValueError`); raised as itself when sources or series disagree on one session |  |
| `market_data.api` | `MissingKeyError` | exception | no key for a live source |  |
| `market_data.api` | `UnknownSourceError` | exception | a source code the store does not declare (`codes`) |  |
| `market_data.api` | `AmbiguousSourceError` | exception | a source code that names several declarations (`codes`) |  |
| `market_data.api` | `UnknownInstrumentError` | exception | inputs that name no instrument (`inputs`) |  |
| `market_data.api` | `NoDataError` | exception | inputs without a row in the range (`inputs`) |  |
| `market_data.api` | `AmbiguousInstrumentError` | exception | inputs that name several instruments (`inputs`, `candidates`: input -> `Candidate`s); also a ticker (or another label) one company held inside the asked range and another holds today, when neither the range's end nor its start names it |  |
| `market_data.api` | `Candidate` | class | one instrument an ambiguous input names; the MCP prints `describe()`, its tests build one with seven positional fields |  |
| `market_data.api` | `_resolve_inputs` | function | the MCP's `instrument_id` of each stored input (`_resolve_inputs(labels, identifiers, on)`) | private, used by the MCP |
| `market_data.api` | `_read` | function | the mapping read that feeds it (`_read(store, contract, at)`) | private, used by the MCP |
| `market_data.api` | `DEFAULT_LIVE_SOURCE` | constant | the live source when none is given (`"tiingo"`) |  |
| `market_data.api` | `LIVE_SOURCES` | constant | the live sources (`("tiingo", "massive")`) |  |
| `market_data.api` | `DEFAULT_MIC` | constant | the default session calendar (`"XNYS"`) |  |
| `market_data.api` | `LIVE_PREFIX` | constant | the prefix of a live input id (`"live:"`) |  |
| `market_data.api` | `LABEL_SCHEMES` | constant | the identifier schemes an input may name |  |
| `market_data.api` | `ACTION_OF_OTHER_SOURCE_DROPPED` | constant | the warning when a corporate action of another source is left out |  |
| `market_data.api` | `RAW_LIVE_SCHEMA` | constant | the output schema of a raw live read |  |
| `market_data.api` | `RAW_SERVER_SCHEMA` | constant | the output schema of a raw store read |  |
| `market_data.api` | `TOTAL_RETURN_LIVE_SCHEMA` | constant | the output schema of a total-return live read |  |
| `market_data.api` | `TOTAL_RETURN_SERVER_SCHEMA` | constant | the output schema of a total-return store read |  |
| `market_data.api` | `PriceHistory` | class | what `price_history` returns: the tables `prices`, `actions` and `left_out`, `missing`, and `repaired` (how many rows of each table a repair wrote) |  |
| `market_data.api` | `HISTORY_PRICES_SCHEMA` | constant | the schema of `PriceHistory.prices` |  |
| `market_data.api` | `HISTORY_ACTIONS_SCHEMA` | constant | the schema of `PriceHistory.actions` |  |
| `market_data.api` | `HISTORY_LEFT_OUT_SCHEMA` | constant | the schema of `PriceHistory.left_out` |  |
| `market_data.adapters.massive` | `MassiveAdapter` | class | the MCP's live Massive adapter (`MassiveAdapter.from_env(sleep=, max_wait_s=)`; reads `max_history_days`, calls `close()`); its tests: `MassiveAdapter(key, transport=, sleep=, max_wait_s=, max_history_days=, now=)` |  |
| `market_data.adapters.massive` | `SOURCE_CODE` | constant | `"massive"` |  |
| `market_data.adapters.massive` | `API_KEY_ENV` | constant | `"MASSIVE_API_KEY"`: the MCP checks that the key is set |  |
| `market_data.adapters.massive` | `DEFAULT_MAX_WAIT_S` | constant | the MCP's default wait budget for a live Massive fetch |  |
| `market_data.adapters.massive` | `MassiveError` | exception | an adapter failure; the MCP reads a wait hint from its message |  |
| `market_data.adapters.massive` | `MassiveKeyError` | exception | a refused key; a message that starts with `Massive answered HTTP 403` is a plan limit |  |
| `market_data.adapters.tiingo` | `TiingoAdapter` | class | the MCP's live Tiingo adapter (`TiingoAdapter.from_env(sleep=, max_wait_s=)`; calls `close()`); its tests: `TiingoAdapter(key, transport=, state_dir=, min_spacing_s=, sleep=, max_wait_s=, now=)` |  |
| `market_data.adapters.tiingo` | `SOURCE_CODE` | constant | `"tiingo"` |  |
| `market_data.adapters.tiingo` | `API_KEY_ENV` | constant | `"TIINGO_API_KEY"` |  |
| `market_data.adapters.tiingo` | `DEFAULT_MAX_WAIT_S` | constant | the MCP's default wait budget for a live Tiingo fetch |  |
| `market_data.adapters.tiingo` | `TiingoError` | exception | an adapter failure; the MCP reads a wait hint from its message |  |
| `market_data.adapters.tiingo` | `TiingoKeyError` | exception | a refused key |  |
| `market_data.adapters.tiingo` | `TiingoQuotaError` | exception | the adapter's own cap (requests a day, unique symbols a month) is reached, raised before any request |  |
| `market_data.etf_catalog` | `CATALOG_CODE` | constant | 0.3.0: the catalogue's code (`"mof_etf_v1"`) |  |
| `market_data.etf_catalog` | `CatalogEntry` | class | 0.3.0: one catalogue row (frozen dataclass) |  |
| `market_data.etf_catalog` | `load_catalog` | function | 0.3.0: `load_catalog(code=CATALOG_CODE) -> list[CatalogEntry]` |  |
| `market_data.etf_catalog` | `CatalogInfo` | class | `code`, `chosen_on`, `selection_note` (the selection bias to state) |  |
| `market_data.etf_catalog` | `catalog_info` | function | `catalog_info(code=CATALOG_CODE) -> CatalogInfo` |  |
| `market_data.etf_catalog` | `ExposureGroup` | class | an exposure group in plain words (`code`, `label`, `keywords`) |  |
| `market_data.etf_catalog` | `load_exposure_groups` | function | `load_exposure_groups(code=CATALOG_CODE) -> dict[str, ExposureGroup]` |  |
| `market_data.etf_catalog` | `search_catalog` | function | the ETFs a few words describe (`search_catalog(query=None, *, asset_class=None, code=CATALOG_CODE) -> list[CatalogEntry]`): the MCP's `market_etfs` tool |  |
| `market_data.profiles` | `build_profiles` | function | 0.3.0: the pure profile builder (`build_profiles(entries, *, identifiers, ncen, series_classes, company_ciks, forms_by_cik, figi_types, first_sessions, load_time)`) |  |
| `market_data.profiles` | `ProfileBuild` | class | 0.3.0: what `build_profiles` returns |  |
| `market_data.acceptance` | `compare_distributions` | function | 0.3.0: two sources' distributions per ex-date (`compare_distributions(actions_a, actions_b, *, tolerance)`) |  |

The messages the MCP matches, both tested: a `MassiveKeyError` on HTTP 403 starts with
`Massive answered HTTP 403`; an adapter error that would wait too long says
`asked to wait <seconds> s, beyond max_wait_s`.

**What `price_history` states.** One row per input and session, one row per action.
- `prices.known_at`: since when the close was known: the session's close, or the instant a replacing
  close was collected (a revised volume moves no date). One row per session, the latest known at
  `as_of`: a price corrected later carries the date of the correction.
- `actions.kind` is `split` or `dividend`. A split's `value` is new shares per old share (2.0 for a
  2:1, 0.1 for a 1:10 reverse split). A dividend's `value` is cash per share in `currency`, counted
  in the shares held after a split of the same ex-date; dividends of one date add up.
  `amount_basis` says `gross` or `net`, null when the source does not. Tiingo's split is its price
  factor, which may include distributions.
- `actions.known_at`: the end of the announcement day when it comes before the ex-date's open, else
  that open, never after the fetch that first saw it; for a changed action, the instant of the change
  (a change of pay date alone is none). A dividend filed per old share is known no earlier than the
  split of its ex-date, which converts it.
- `repaired_at` (both tables): when `market-data repair` wrote the value returned, null when it is the
  source's own. A repair moves no `known_at`: the value counts from the day of the one it replaces, and
  an action it added from its ex-date's open on the calendar of `mic` (the store does not say the
  exchange; from the repair itself when that calendar does not reach the ex-date). A source that sends
  its old value again after a repair corrects nothing: the value has its first date. `PriceHistory.repaired` counts these rows, for a
  backtest to say that it used repaired values. An `as_of` before `repaired_at` gives the old value.
- A source that moves an ex-date leaves both the old action and the new one, as in the total return of
  `api.prices`.
- An action on or before the first valid close of the range, or after its last one, is listed but
  enters no return.
- An action announced before its ex-date is not returned while `as_of` is before that date, even once
  its `known_at` has passed.
- On a session where the price currency changes, `prices(adjust="total_return")` counts a return of 0;
  a total return rebuilt from `price_history` does not, so the two levels differ from that session on.
- `left_out`: the actions of the range that were not applied, with the reason (the flags of
  `prices(adjust="total_return")`). A split left out leaves a false jump in the closes. `repaired_at`
  is not null there when a repair wrote the action's own content (took away a spin-off's amount, for
  instance); `PriceHistory.repaired` counts these rows under `left_out`.
- `missing`: the inputs without a row in `prices` (from a store: no error, as for `api.prices`).
- Live from Massive, the call pages through every dividend and split of the whole market over the
  range.

**Flag `private, used by the MCP`.** The MCP reads an input's `instrument_id` through two private
helpers of the server profile, since the API exports no resolver. They are held to the same promise
as the rest of the table until a public resolver replaces them; whether to add one is Marc's call.

The MCP pins `myopenfund-market-data>=0.1.1,<0.2` today: to read 0.3.0 it must lift that cap.

## Command line

`market-data`, with the commands `load-history`, `declare`, `fetch`, `map`, `build`,
`index-reference`, `profiles`, `compositions`, `report`, `repair` and `daily`. `daily` is the nightly job of
the NAS stack: the image started without arguments runs `market-data daily --write` at
`DAILY_CRON`; with arguments it runs them as given (`market-data daily --check`). Their options are in the README.
Adding an option is compatible; removing or renaming one is not.

- `market-data profiles [--catalog CODE] [--ncen-quarters YYYYqN ...] [--series-year YEAR]
  [--identifiers FILE] [--write]`.
- `market-data compositions [--index SPX NDX] [--since DATE] [--from-archive] [--rebuild | --compare]
  [--write]`.

## Entry-point groups

- `market_data.adapters`: one entry per source code, a zero-argument callable returning an adapter
  (`massive` and `tiingo` ship here).
- `open_data_store.sources`: `market_data = market_data.sources:sources`, the source declarations
  open-data-store reads.

## Environment

The names the NAS stack sets for market-data (nas-stacks `stacks/market-data`) keep their meaning:
`DAILY_CRON` (read by the image's entrypoint), `MASSIVE_API_KEY`,
`TIINGO_API_KEY`, `OPENFIGI_API_KEY`, `NTFY_URL`, `MOF_MARKET_ADAPTERS`, `MOF_MARKET_ARCHIVE`,
`MOF_MARKET_REPORTS`, `MOF_MARKET_STATE_DIR`, `MOF_MARKET_EXCEPTIONS`, `MOF_MARKET_MANUAL_MAPPING`,
`MOF_DAILY_PRICE_PRECEDENCE`, `MOF_DAILY_SNAPSHOT_PRECEDENCE` and `MOF_DAILY_PUBLICATION_DELAY_MIN`.
The `OPEN_DATA_STORE_*` names it also sets belong to open-data-store. The other settings, and every
default, are in the README.
