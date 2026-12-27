"""Shared synthetic fixtures for the daily-job tests.

- ``make_prices``: a ``prices``-schema table from ``(source_code, valid_date)`` pairs.
- ``no_network``: any real HTTP transport raises (fake transports only).
- ``fake_figi``: a fake OpenFIGI client class (``FakeFigi``) recording the tickers it is sent.
- ``daily_world``: a file-catalogue store with the market contracts and ``sources`` approved, a
  synthetic history export under source ``my_export`` (index ``IDX1``, members AAA, BBB, CCC and
  DDD, the newest snapshot about three weeks back), loaded, mapped and published through the CLI;
  fake Massive, Tiingo and ntfy transports that record every request; ``catch_up(end)`` runs the
  Massive catch-up (symbols, prices up to ``end``, actions, map, build, publish) through the CLI,
  following ``tests/test_end_to_end.py``. Every name, FIGI and price here is made up; dates are
  relative to today (Massive's free plan only serves recent sessions).
"""

from __future__ import annotations

import csv
import dataclasses
import json
import math
import time as _time
from collections.abc import Callable, Iterable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pyarrow as pa
import pytest
from open_data_store.config import StoreConfig
from open_data_store.contracts.standard.market import MARKET_CONTRACTS, PRICES
from open_data_store.contracts.standard.sources import SOURCES
from open_data_store.market.asof import sessions
from open_data_store.publisher import approve_contract, publish_pending
from open_data_store.reader import Store

from market_data import cli, pipeline
from market_data.adapters._quota import STATE_DIR_ENV
from market_data.adapters.massive import MassiveAdapter
from market_data.adapters.tiingo import TiingoAdapter
from market_data.archive import RawArchive
from market_data.daily.config import DailyConfig
from market_data.daily.publish import MARKET_TABLES

SALT = "synthetic-daily-salt-0123456789"
MASSIVE_KEY = "synthetic-massive-key-daily"
TIINGO_KEY = "synthetic-tiingo-key-daily"
HISTORY = "my_export"
INDEX = "IDX1"
NTFY_URL = "https://ntfy.invalid/synthetic-topic"
# ticker -> composite FIGI (made up)
FIGI = {
    "AAA": "BBG000SYND01",
    "BBB": "BBG000SYND02",
    "CCC": "BBG000SYND03",
    "DDD": "BBG000SYND04",
}
BASE = {"AAA": 50.0, "BBB": 8.0, "CCC": 120.0, "DDD": 33.0}
# The world's own delay, for its calendar and its job alike: a session due for one and not for the
# other fails every test run between the two (close + 2 h to close + 6 h, each weekday).
PUBLICATION_DELAY = timedelta(hours=2)


@pytest.fixture
def make_prices() -> Callable[[Iterable[tuple[str, date]]], pa.Table]:
    """A ``prices``-schema table from ``(source_code, valid_date)`` pairs, other columns null."""

    def build(rows: Iterable[tuple[str, date]]) -> pa.Table:
        rows = list(rows)
        cols = {f.name: [None] * len(rows) for f in PRICES.schema}
        cols["source_code"] = [s for s, _ in rows]
        cols["valid_date"] = [d for _, d in rows]
        return pa.table(cols, schema=PRICES.schema)

    return build


@pytest.fixture
def fake_figi() -> type:
    """The fake OpenFIGI client class (``FakeFigi``)."""
    return FakeFigi


@pytest.fixture
def no_network(monkeypatch):
    """Every real HTTP transport raises: a test may only reach fake (Mock) transports."""

    def refuse(self, request):  # pragma: no cover - only reached by a bug
        raise AssertionError(f"real network call attempted: {request.url.host}")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", refuse)


def close(symbol: str, day: date) -> float:
    n = day.toordinal()
    return round(BASE.get(symbol, 10.0) * (1.0 + 0.03 * math.sin((n + len(symbol)) / 5.0)), 2)


class Calendar:
    """XNYS sessions whose close plus the default publication delay is already past at ``now``
    (default: the real time; a test pins it to stay off the real date)."""

    def __init__(self, now: datetime | None = None) -> None:
        now = datetime.now(UTC) if now is None else now
        self.now = now
        cal = sessions("XNYS", now.date() - timedelta(days=130), now.date())
        self.due: list[date] = [
            d
            for d, c in zip(
                cal["session_date"].to_pylist(), cal["close_utc"].to_pylist(), strict=True
            )
            if c + PUBLICATION_DELAY <= now
        ]
        self.close_utc = dict(
            zip(cal["session_date"].to_pylist(), cal["close_utc"].to_pylist(), strict=True)
        )
        self.history = self.due[-70:-12]
        self.snapshots = [self.history[0], self.history[30], self.history[-1]]
        self.export = datetime.combine(self.history[-1], datetime.min.time(), UTC) + timedelta(
            days=1, hours=2
        )

    def delay_until(self, day: date) -> timedelta:
        """A publication delay making ``day`` the newest due session (whole minutes)."""
        gap = self.now - self.close_utc[day]
        return timedelta(minutes=int(gap.total_seconds() // 60) - 1)


def write_export(directory: Path, cal: Calendar) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    manifest = {
        "export_time": cal.export.isoformat(),
        "adjustment": "none",
        "dates_timezone": "exchange",
        "dividends": "gross",
        "source_description": "synthetic daily-job export",
        "source_code": HISTORY,
        "licence": "synthetic terms (fake data)",
    }
    (directory / "manifest.json").write_text(json.dumps(manifest))
    members = {f"{t} UN Equity": t for t in FIGI}
    with (directory / "securities.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["member_id", "name", "composite_figi", "exchange_code", "last_ticker"])
        for member, t in members.items():
            w.writerow([member, f"{t} Synthetic Corp", FIGI[t], "UN", t])
    with (directory / "prices_daily.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["member_id", "date", "close", "volume", "currency"])
        for member, t in members.items():
            for d in cal.history:
                w.writerow([member, d.isoformat(), close(t, d), 1000, "USD"])
    with (directory / "index_snapshots.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["date", "index", "member_id", "weight"])
        for d in cal.snapshots:
            for member in members:
                w.writerow([d.isoformat(), INDEX, member, ""])
    with (directory / "corporate_actions.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["member_id", "source_action_type", "ex_date", "amount", "currency"])
        w.writerow(["AAA UN Equity", "Regular Cash", cal.history[30].isoformat(), 0.2, "USD"])


class FakeMassive:
    """Massive answers for every ticker of ``FIGI``; ``empty_days`` answer empty, ``absent``
    leaves a ticker out of the grouped answers from a date on; ``extra`` tickers are priced but
    in no tickers list, ``no_figi`` tickers are listed without a composite FIGI (both reach
    OpenFIGI). ``active``: when set, the active list's rows (default: ``FIGI``'s tickers);
    ``inactive``: more rows of the inactive list. ``scale``: ticker -> (first session, factor)
    multiplies its grouped closes from that session on (a jump). ``fail``: path fragment -> HTTP
    status answered for any request whose path holds it (e.g. ``{"/reference/tickers": 400}``).
    ``requests``: every path asked."""

    def __init__(self) -> None:
        self.requests: list[str] = []
        self.empty_days: set[date] = set()
        self.absent: dict[str, date] = {}
        self.extra: list[str] = []
        self.no_figi: set[str] = set()
        self.active: list[dict] | None = None
        self.inactive: list[dict] = []
        self.scale: dict[str, tuple[date, float]] = {}
        self.fail: dict[str, int] = {}
        self.today_refused: set[date] = set()  # grouped sessions answered 403 "today's data"
        self.now: datetime | None = None  # the adapter's clock (None: the real time)
        self._tick = iter(range(10**9))

    def _close(self, t: str, day: date) -> float:
        first, factor = self.scale.get(t, (None, 1.0))
        return close(t, day) * (factor if first is not None and day >= first else 1.0)

    def handler(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == f"Bearer {MASSIVE_KEY}"
        path = request.url.path
        self.requests.append(path)
        for fragment, status in self.fail.items():
            if fragment in path:
                return httpx.Response(status, json={"status": "ERROR"})
        if "/aggs/grouped/" in path:
            day = date.fromisoformat(path.rsplit("/", 1)[1])
            if day in self.today_refused:
                message = "Attempted to request today's data before end of day. Please upgrade"
                return httpx.Response(403, json={"status": "NOT_AUTHORIZED", "message": message})
            stamp = int(datetime(day.year, day.month, day.day, 21, tzinfo=UTC).timestamp() * 1000)
            names = [] if day in self.empty_days else [
                t for t in [*FIGI, *self.extra] if t not in self.absent or day < self.absent[t]
            ]  # fmt: skip
            rows = [
                {"T": t, "o": self._close(t, day), "h": self._close(t, day),
                 "l": self._close(t, day), "c": self._close(t, day), "v": 2000, "t": stamp}
                for t in names
            ]  # fmt: skip
            body = {"status": "OK", "adjusted": False, "resultsCount": len(rows), "results": rows}
            return httpx.Response(200, json=body)
        if path.endswith("/reference/tickers"):
            if request.url.params["active"] == "true":
                rows = self.active if self.active is not None else [
                    {"ticker": t, "market": "stocks", "active": True}
                    | ({} if t in self.no_figi else {"composite_figi": f})
                    for t, f in FIGI.items()
                ]  # fmt: skip
            else:
                rows = [
                    {"ticker": "OLDX", "market": "stocks", "active": False,
                     "composite_figi": "BBG000SYND99", "delisted_utc": "2015-03-02T00:00:00Z"},
                    *self.inactive,
                ]  # fmt: skip
            return httpx.Response(200, json={"status": "OK", "results": rows})
        if path.endswith(("/dividends", "/splits")):
            return httpx.Response(200, json={"status": "OK", "results": []})
        return httpx.Response(404, json={"status": "NOT_FOUND"})

    def make(self) -> MassiveAdapter:
        return MassiveAdapter(
            MASSIVE_KEY,
            transport=httpx.MockTransport(self.handler),
            sleep=lambda s: None,
            clock=lambda: next(self._tick) * 100.0,
            **({} if self.now is None else {"now": lambda: self.now}),
        )

    def grouped(self) -> list[str]:
        return [p for p in self.requests if "/aggs/grouped/" in p]


class FakeFigi:
    """An OpenFIGI client: a composite FIGI for every ticker (``FIGI``'s, else one from the
    ticker's last two characters), "no identifier found" for ``refuse``. ``sent``: the tickers
    of each ``map`` call."""

    keyed = True

    def __init__(self, refuse: set[str] = frozenset()) -> None:
        self.refuse = set(refuse)
        self.sent: list[list[str]] = []

    @staticmethod
    def figi(ticker: str) -> str:
        return FIGI.get(ticker) or f"BBG000SYNX{ticker[-2:]}"  # extra tickers: X01, X02...

    def map(self, jobs):
        self.sent.append([j["idValue"] for j in jobs])
        return [
            {"warning": "No identifier found."}
            if j["idValue"] in self.refuse
            else {
                "data": [
                    {
                        "figi": self.figi(j["idValue"]),
                        "compositeFIGI": self.figi(j["idValue"]),
                        "ticker": j["idValue"],
                        "exchCode": "US",
                        "securityType": "Common Stock",
                        "marketSector": "Equity",
                    }
                ]
            }  # fmt: skip
            for j in jobs
        ]

    def close(self) -> None:
        pass


class FakeTiingo:
    """Tiingo answers every session of the range for the tickers of ``FIGI`` (their spelling),
    a not-found 404 for any ticker in ``unknown``, the HTTP status ``fail`` gives for any ticker
    in it. ``requests``: every ticker asked."""

    def __init__(self, cal: Calendar) -> None:
        self.cal = cal
        self.requests: list[str] = []
        self.unknown: set[str] = set()
        self.fail: dict[str, int] = {}
        self._tick = iter(range(10**9))

    def handler(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == f"Token {TIINGO_KEY}"
        ticker = request.url.path.split("/")[3]
        self.requests.append(ticker)
        if ticker in self.fail:
            return httpx.Response(self.fail[ticker], json={"detail": "synthetic failure"})
        if ticker in self.unknown or ticker not in FIGI:
            return httpx.Response(404, json={"detail": f"Error: Ticker '{ticker}' not found"})
        lo = date.fromisoformat(request.url.params["startDate"])
        hi = date.fromisoformat(request.url.params["endDate"])
        rows = [
            {"date": f"{d.isoformat()}T00:00:00.000Z", "open": close(ticker, d),
             "high": close(ticker, d), "low": close(ticker, d), "close": close(ticker, d),
             "volume": 500, "adjOpen": close(ticker, d), "adjHigh": close(ticker, d),
             "adjLow": close(ticker, d), "adjClose": close(ticker, d), "adjVolume": 500,
             "divCash": 0.0, "splitFactor": 1.0}
            for d in self.cal.due
            if lo <= d <= hi
        ]  # fmt: skip
        return httpx.Response(200, json=rows)

    def make(self) -> TiingoAdapter:
        return TiingoAdapter(
            TIINGO_KEY,
            transport=httpx.MockTransport(self.handler),
            state_dir=None,
            sleep=lambda s: None,
            clock=lambda: 1.7e9 + next(self._tick) * 100.0,
        )


class FakeNtfy:
    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.status = 200

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.sent.append(
            {
                "title": request.headers["title"],
                "priority": request.headers["priority"],
                "body": request.content.decode(),
            }
        )
        return httpx.Response(self.status)


@dataclasses.dataclass
class DailyWorld:
    cal: Calendar
    paths: dict[str, Path]
    cfg: StoreConfig
    massive: FakeMassive
    tiingo: FakeTiingo
    ntfy: FakeNtfy

    def config(self, **overrides) -> DailyConfig:
        # the world's store holds no ETF catalogue: judge index members only (the catalogue's
        # own tests live in test_catalog_verdict.py)
        base = DailyConfig.from_env(
            {"MOF_DAILY_VERDICT_INDICES": INDEX, "MOF_DAILY_VERDICT_UNIVERSE": "indices"}
        )
        given = {"publication_delay": PUBLICATION_DELAY} | overrides
        return dataclasses.replace(base, ntfy_url=NTFY_URL, **given)

    def deps(self, **overrides):
        from market_data.daily.publish import _run_subprocess
        from market_data.daily.run import DailyDeps

        values = dict(
            now=lambda: datetime.now(UTC),
            massive=self.massive.make,
            tiingo=self.tiingo.make,
            openfigi=lambda: None,
            store_config=self.cfg,
            archive=RawArchive(self.paths["archive"]),
            reports=self.paths["reports"],
            backups=self.paths["store"] / "backups",
            state_dir=None,
            run_cmd=_run_subprocess,
            sleep=lambda s: None,
            http=httpx.Client(transport=httpx.MockTransport(self.ntfy.handler)),
        )
        values.update(overrides)
        return DailyDeps(**values)

    def run(self, *, write: bool = True, deps=None, **overrides):
        from market_data.daily.run import run_daily

        return run_daily(self.config(**overrides), deps or self.deps(), write=write)

    def catch_up(self, end: date, start: date | None = None, figi: FakeFigi | None = None) -> None:
        """The Massive catch-up (spec §6.1) from ``start`` (default: four sessions before the
        history's end) to ``end``, through the CLI, then published; ``figi``: the map asks this
        fake OpenFIGI client (``map --openfigi``)."""
        start = start or self.cal.history[-4]
        for kind, extra in (
            ("symbols", ()),
            ("prices", ("--from", start.isoformat(), "--to", end.isoformat())),
            ("actions", ("--from", start.isoformat(), "--to", end.isoformat())),
        ):
            assert (
                cli.main(["fetch", "--write", "--source", "massive", "--kind", kind, *extra]) == 0
            )
        if figi is None:
            assert cli.main(["map", "--write"]) in (0, 3)  # ok or degraded
        else:
            from market_data.resolve import openfigi

            original = openfigi.OpenFigiClient
            openfigi.OpenFigiClient = type("Fake", (), {"from_env": staticmethod(lambda: figi)})
            try:
                assert cli.main(["map", "--write", "--openfigi"]) in (0, 3)  # ok or degraded
            finally:
                openfigi.OpenFigiClient = original
        publish(self.cfg)
        assert cli.main(["build", "--write", "--source", "massive"]) in (0, 3)  # ok or degraded
        publish(self.cfg)
        self.massive.requests.clear()

    def read(self, table: str) -> pa.Table:
        with Store.open(self.cfg) as store:
            if not store.is_published(table):
                return pa.table({})
            return store.read_asof(table, datetime.now(UTC))

    def rows(self) -> dict[str, int]:
        return {t: self.read(t).num_rows for t in MARKET_TABLES}

    def landed(self) -> list[Path]:
        """Pending batch directories (the publisher's rule: no ``_``/``.`` table dirs, no
        ``.tmp-`` batches)."""
        landing = self.cfg.landing
        if not landing.is_dir():
            return []
        return sorted(
            p
            for p in landing.glob("*/*")
            if p.is_dir()
            and not p.parent.name.startswith(("_", "."))
            and not p.name.startswith(".tmp-")
        )

    def instrument_of(self, ticker: str) -> str:
        ids = self.read("instrument_identifiers").to_pylist()
        found = {
            r["instrument_id"]
            for r in ids
            if r["id_scheme"] == "composite_figi" and r["id_value"] == FIGI[ticker]
        }
        assert len(found) == 1
        return found.pop()

    def reports(self) -> list[dict]:
        return [
            json.loads(p.read_text())
            for p in sorted(self.paths["reports"].glob("daily-*-report.json"))
        ]

    def dumps(self) -> list[Path]:
        return sorted((self.paths["store"] / "backups").glob("market-daily-*.dump"))


def publish(cfg: StoreConfig) -> int:
    result = publish_pending(cfg)
    assert result.exit_code == 0 and not result.quarantined
    return sum(p["rows"] for p in result.published)


def _ticking_from(start: datetime) -> type[datetime]:
    """``datetime`` whose ``now`` starts at ``start`` and goes on at the real pace."""
    began = _time.monotonic()

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            moment = start + timedelta(seconds=_time.monotonic() - began)
            return moment.astimezone(tz)

    return Clock


@pytest.fixture
def daily_world(request, tmp_path, monkeypatch) -> DailyWorld:
    """The daily world; parametrized indirectly with an aware datetime, its calendar's "now"
    (default: the real time). Pinned, the commands read the clock of that day too, from twelve hours
    before: with the real one the store is as old as the pin, and the mapping judges its spans
    stale a few weeks later."""
    pinned = getattr(request, "param", None)
    cal = Calendar(pinned)
    if pinned is not None:
        clock = _ticking_from(pinned - timedelta(hours=12))
        monkeypatch.setattr(cli, "datetime", clock)
        monkeypatch.setattr(pipeline, "datetime", clock)
    paths = {k: tmp_path / k for k in ("archive", "reports", "store", "export")}
    cfg = StoreConfig(data_root=paths["store"], catalog=str(tmp_path / "meta.ducklake"))
    for c in (*MARKET_CONTRACTS, SOURCES):
        approve_contract(cfg, c, "test")
    for name, value in (
        ("MOF_MARKET_ARCHIVE", paths["archive"]),
        ("MOF_MARKET_REPORTS", paths["reports"]),
        ("OPEN_DATA_STORE_DATA_ROOT", paths["store"]),
        ("OPEN_DATA_STORE_CATALOG", cfg.catalog),
        ("MOF_MARKET_TOKEN_SALT", SALT),
        ("MOF_MARKET_ADAPTERS", "massive,tiingo"),
        (STATE_DIR_ENV, "off"),
        ("MOF_DAILY_VERDICT_UNIVERSE", "indices"),  # no catalogue in this store
        ("MOF_DAILY_PUBLICATION_DELAY_MIN", int(PUBLICATION_DELAY.total_seconds() // 60)),
    ):
        monkeypatch.setenv(name, str(value))
    for var in (
        "MOF_MARKET_MANUAL_MAPPING",
        "TIINGO_API_KEY",
        "MASSIVE_API_KEY",
        "OPENFIGI_API_KEY",
        "NTFY_URL",
        "MOF_MARKET_EXCEPTIONS",
    ):
        monkeypatch.delenv(var, raising=False)
    world = DailyWorld(cal, paths, cfg, FakeMassive(), FakeTiingo(cal), FakeNtfy())
    monkeypatch.setattr(cli, "make_adapter", lambda source: world.massive.make())
    write_export(paths["export"], cal)
    assert cli.main(["load-history", "--dir", str(paths["export"]), "--write"]) == 0
    assert cli.main(["map", "--write", "--no-existing"]) in (0, 3)  # ok or degraded
    publish(cfg)
    return world
