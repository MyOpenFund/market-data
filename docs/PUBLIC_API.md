# Public API

The names consumers may import, at their current paths. Everything else is internal and may
change without notice. Changes are additive first: a name is deprecated before it is removed
within 0.x.

**Partial list.** This file starts with the names added in 0.3.0 (the ETF catalogue). The full
public surface of the package is still to be declared; until then, the README describes what is
stable. `tests/test_public_api.py` imports every name listed here.

## ETF catalogue

- `market_data.etf_catalog.CATALOG_CODE` — `"mof_etf_v1"`.
- `market_data.etf_catalog.CatalogEntry` — one catalogue row (frozen dataclass).
- `market_data.etf_catalog.load_catalog` — `load_catalog(code=CATALOG_CODE) -> list[CatalogEntry]`.
- `market_data.profiles.build_profiles` — the pure profile builder (`ProfileBuild`).
- `market_data.profiles.ProfileBuild`
- `market_data.acceptance.compare_distributions` — two sources' distributions per ex-date.

## Command line

- `market-data profiles [--catalog CODE] [--ncen-quarter YYYYqN] [--series-year YEAR]
  [--identifiers FILE] [--write]`.
- `market-data compositions [--index SPX NDX] [--since DATE] [--from-archive] [--rebuild | --compare]
  [--write]`.
