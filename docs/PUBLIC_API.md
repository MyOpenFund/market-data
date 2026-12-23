# Public API

The names below are the public surface of market-data: what other MyOpenFund code and your own
notebooks may import. The list covers three sources:
- the surface myopenfund-mcp uses (`a17096f`, `git grep market_data` over `src/` and `tests/`);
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
- the members the MCP reads are still there, and the constants keep their values;
- the error classes keep their bases;
- the commands, the entry-point groups and the environment names below still exist.

A refactor that would break a user fails market-data CI. Adding a name to the surface means adding
it to both this table and the test.

| module | name | kind | who uses it, and for what |
|---|---|---|---|
| `market_data` | `__version__` | constant | the MCP refuses live Massive prices from an installed release that dates them one session early |
| `market_data.api` | `prices` | function | daily prices from the store (`profile="server"`) or a live source (`profile="none"`, `adapter=`): the MCP's `market_prices` tool and notebooks (`prices(instruments, start, end, *, source, adjust, profile, store, api_key, as_of, mic, adapter, precedence, actions_from)`) |
| `market_data.api` | `effective_precedence` | function | the source order of a store read (`effective_precedence(given, present, adapters_order)`) |
| `market_data.api` | `ApiError` | exception | base of the errors below (a `ValueError`); raised as itself when sources or series disagree on one session |
| `market_data.api` | `MissingKeyError` | exception | no key for a live source |
| `market_data.api` | `UnknownSourceError` | exception | a source code the store does not declare (`codes`) |
| `market_data.api` | `AmbiguousSourceError` | exception | a source code that names several declarations (`codes`) |
| `market_data.api` | `UnknownInstrumentError` | exception | inputs that name no instrument (`inputs`) |
| `market_data.api` | `NoDataError` | exception | inputs without a row in the range (`inputs`) |
| `market_data.api` | `AmbiguousInstrumentError` | exception | inputs that name several instruments (`inputs`, `candidates`) |
| `market_data.api` | `DEFAULT_LIVE_SOURCE` | constant | the live source when none is given (`"tiingo"`) |
| `market_data.api` | `LIVE_SOURCES` | constant | the live sources (`("tiingo", "massive")`) |
| `market_data.api` | `DEFAULT_MIC` | constant | the default session calendar (`"XNYS"`) |
| `market_data.api` | `LIVE_PREFIX` | constant | the prefix of a live input id (`"live:"`) |
| `market_data.api` | `LABEL_SCHEMES` | constant | the identifier schemes an input may name |
| `market_data.api` | `ACTION_OF_OTHER_SOURCE_DROPPED` | constant | the warning when a corporate action of another source is left out |
| `market_data.api` | `RAW_LIVE_SCHEMA` | constant | the output schema of a raw live read |
| `market_data.api` | `RAW_SERVER_SCHEMA` | constant | the output schema of a raw store read |
| `market_data.api` | `TOTAL_RETURN_LIVE_SCHEMA` | constant | the output schema of a total-return live read |
| `market_data.api` | `TOTAL_RETURN_SERVER_SCHEMA` | constant | the output schema of a total-return store read |
| `market_data.adapters.massive` | `MassiveAdapter` | class | the MCP's live Massive adapter (`MassiveAdapter.from_env(sleep=, max_wait_s=)`; reads `max_history_days`, calls `close()`) |
| `market_data.adapters.massive` | `SOURCE_CODE` | constant | `"massive"` |
| `market_data.adapters.massive` | `API_KEY_ENV` | constant | `"MASSIVE_API_KEY"`: the MCP checks that the key is set |
| `market_data.adapters.massive` | `DEFAULT_MAX_WAIT_S` | constant | the MCP's default wait budget for a live Massive fetch |
| `market_data.adapters.massive` | `MassiveError` | exception | an adapter failure; the MCP reads a wait hint from its message |
| `market_data.adapters.massive` | `MassiveKeyError` | exception | a refused key; a message that starts with `Massive answered HTTP 403` is a plan limit |
| `market_data.adapters.tiingo` | `TiingoAdapter` | class | the MCP's live Tiingo adapter (`TiingoAdapter.from_env(sleep=, max_wait_s=)`; in its tests `TiingoAdapter(key, transport=, ...)`; calls `close()`) |
| `market_data.adapters.tiingo` | `SOURCE_CODE` | constant | `"tiingo"` |
| `market_data.adapters.tiingo` | `API_KEY_ENV` | constant | `"TIINGO_API_KEY"` |
| `market_data.adapters.tiingo` | `DEFAULT_MAX_WAIT_S` | constant | the MCP's default wait budget for a live Tiingo fetch |
| `market_data.adapters.tiingo` | `TiingoError` | exception | an adapter failure; the MCP reads a wait hint from its message |
| `market_data.adapters.tiingo` | `TiingoKeyError` | exception | a refused key |
| `market_data.adapters.tiingo` | `TiingoQuotaError` | exception | the free plan's quota is spent |
| `market_data.etf_catalog` | `CATALOG_CODE` | constant | 0.3.0: the catalogue's code (`"mof_etf_v1"`) |
| `market_data.etf_catalog` | `CatalogEntry` | class | 0.3.0: one catalogue row (frozen dataclass) |
| `market_data.etf_catalog` | `load_catalog` | function | 0.3.0: `load_catalog(code=CATALOG_CODE) -> list[CatalogEntry]` |
| `market_data.profiles` | `build_profiles` | function | 0.3.0: the pure profile builder (`build_profiles(entries, *, identifiers, ncen, series_classes, company_ciks, forms_by_cik, figi_types, first_sessions, load_time)`) |
| `market_data.profiles` | `ProfileBuild` | class | 0.3.0: what `build_profiles` returns |
| `market_data.acceptance` | `compare_distributions` | function | 0.3.0: two sources' distributions per ex-date (`compare_distributions(actions_a, actions_b, *, tolerance)`) |

Relied on but not imported, so outside the import test (written down here):
- the error messages the MCP matches: `Massive answered HTTP 403` at the start of a
  `MassiveKeyError`, and the wait hint of an adapter error;
- the `inputs`, `codes` and `candidates` attributes of the `api` errors;
- the output columns of `api.prices` (its schemas above).

The MCP pins `myopenfund-market-data>=0.1.1,<0.2` today: to read 0.3.0 it must lift that cap.

## Command line

`market-data`, with the commands `load-history`, `declare`, `fetch`, `map`, `build`,
`index-reference`, `profiles`, `compositions`, `report` and `daily`. `daily` is the nightly job of
the NAS stack (`market-data daily`, `market-data daily --check`). Their options are in the README.
Adding an option is compatible; removing or renaming one is not.

- `market-data profiles [--catalog CODE] [--ncen-quarter YYYYqN] [--series-year YEAR]
  [--identifiers FILE] [--write]`.
- `market-data compositions [--index SPX NDX] [--since DATE] [--from-archive] [--rebuild | --compare]
  [--write]`.

## Entry-point groups

- `market_data.adapters`: one entry per source code, a zero-argument callable returning an adapter
  (`massive` and `tiingo` ship here).
- `open_data_store.sources`: `market_data = market_data.sources:sources`, the source declarations
  open-data-store reads.

## Environment

The names the NAS stack sets (nas-stacks `stacks/market-data`) keep their meaning: `MASSIVE_API_KEY`,
`TIINGO_API_KEY`, `OPENFIGI_API_KEY`, `NTFY_URL`, `MOF_MARKET_ADAPTERS`, `MOF_MARKET_ARCHIVE`,
`MOF_MARKET_REPORTS`, `MOF_MARKET_STATE_DIR`, `MOF_MARKET_EXCEPTIONS`, `MOF_MARKET_MANUAL_MAPPING`,
`MOF_DAILY_PRICE_PRECEDENCE`, `MOF_DAILY_SNAPSHOT_PRECEDENCE` and `MOF_DAILY_PUBLICATION_DELAY_MIN`.
The other settings, and every default, are in the README.
