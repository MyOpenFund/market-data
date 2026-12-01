# Changelog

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
