# NAS recipe: daily job

One container (`daily`) runs `market-data daily --write` on a schedule under supercronic. It joins
the store's compose network (`open-data-store_default`) and mounts the store's data directory and
a private directory (archive, reports, state, exceptions file).

## Set up

1. Copy `.env.example` to `.env` and fill in every empty value (user and group as `uid:gid`, the
   two host directories, the catalogue database name (`OPEN_DATA_STORE_CATALOG_DB`, as in the store stack), the publisher password, the provider keys, the notification URL).
   `.env` is never committed.
2. Put `exceptions.csv` in the private directory (format: see the main README, "Daily job").
   When a reviewed manual mapping exists, put it there as `manual_mapping.csv` and uncomment
   `MOF_MARKET_MANUAL_MAPPING` in `compose.yaml`; set it only when the file is present.
3. `docker compose up -d`.

## Schedule

`DAILY_CRON` (five fields, read by the image entrypoint) defaults to `30 4 * * 2-6` in the
`Europe/Paris` time zone: 04:30 Tuesday to Saturday, 22:30 ET most of the year. Since the 23/5
extended hours the Massive free plan serves a session by about 20:20 ET (probe 2026-12-11).
Change it in `.env` if needed.

## Check, manual run (Dockge)

The stack runs in Dockge: no shell on the NAS is needed. Once the stack is up, open the `daily`
container's terminal in Dockge and run:

```
market-data daily --check            # the deploy preflight
market-data daily                    # dry run: the plan and the verdict, nothing written
market-data daily --write            # a manual run (the job lock keeps it from overlapping)
```

## First watched night

A member lacking a price before the junction (the export's last session to the daily source's
first) may make the first dry run show `session_not_published` cells, and the first `--write`
ask the daily source for a few earlier sessions (within `MOF_DAILY_GAP_RETRY_SESSIONS`). This
resolves itself once those sessions are priced; it is not a failure of the setup.

## Index members from Wikipedia (optional)

Off by default. To stop depending on a monthly export, set these four in `.env`, together:

| Variable | Value |
|---|---|
| `MOF_DAILY_COMPOSITIONS` | `wikipedia` |
| `MOF_WIKIPEDIA_USER_AGENT` | a tool name and a contact, e.g. `my-market-store/1.0 (jane@example.org)` |
| `MOF_COMPOSITIONS_SINCE` | the first session after the newest composition you loaded, e.g. `2026-11-02` |
| `MOF_DAILY_SNAPSHOT_PRECEDENCE` | `private_history wikipedia`: yours first; without `wikipedia` the job refuses to start |

The store must have approved `index_snapshots:1` and `index_changes:1`. In the `daily` container's
terminal, `market-data daily --check` says what is missing, and `market-data compositions` (a dry
run) which pages the first night will ask. What the report and the notification then show, and what
to do when a conflict stays: main README, "Index compositions from Wikipedia".

## Settings

Precedence is set in `.env` (`MOF_DAILY_PRICE_PRECEDENCE`, `MOF_DAILY_SNAPSHOT_PRECEDENCE`).
Every other `MOF_DAILY_*` setting has a default; list it in `.env` only to change it, and never
as an empty value (a setting that is set but empty is an error). They are all listed, commented,
in `.env.example` and described in the main README.

## Image

The store version is a build argument, `OPEN_DATA_STORE_VERSION` (default `0.6.0`), used as a pip
constraint: it must equal the store stack's version. `pg_dump` is `postgresql-client-16` from the
PGDG repository, so dumps restore with the store stack's `postgres:16` tools.


`ghcr.io/myopenfund/market-data`: `:main`, `:<commit>` and `:vX.Y.Z`, built by the `image`
workflow. The root file system is read-only; the crontab is generated in `/tmp`.
