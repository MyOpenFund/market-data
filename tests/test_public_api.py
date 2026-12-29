"""The public surface of market-data (docs/PUBLIC_API.md) stays importable and keeps accepting the
calls its users make, so a refactor that would break myopenfund-mcp, a notebook or the NAS stack
fails here.

``PUBLIC`` holds ``(module, name, calls)``: ``calls`` lists, per call, the number of positional
arguments and the keyword names a user passes (myopenfund-mcp ``7d04044``, ``src/`` and
``tests/``; the notebook API's documented signature), or None for a name only imported (a
constant, an exception, a schema). A class's calls are checked against the class itself (its
``__init__``); ``CLASS_CALLS`` holds the calls made on a class's methods."""

from __future__ import annotations

import importlib
import inspect
import re
from importlib.metadata import entry_points
from pathlib import Path

import httpx
import pytest

from market_data import cli

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs" / "PUBLIC_API.md"

PRICES_KEYWORDS = (
    "source",
    "adjust",
    "profile",
    "store",
    "api_key",
    "as_of",
    "mic",
    "adapter",
    "precedence",
    "actions_from",
)


def call(positional: int = 0, *keywords: str) -> tuple[int, tuple[str, ...]]:
    return positional, keywords


PUBLIC: list[tuple[str, str, list | None]] = [
    ("market_data", "__version__", None),
    (
        "market_data.api",
        "prices",
        [
            call(3, *PRICES_KEYWORDS),
            call(3, "adjust", "source", "profile", "store", "precedence", "as_of"),
            call(3, "source", "adjust", "profile", "adapter"),
        ],
    ),  # fmt: skip
    (
        "market_data.api",
        "price_history",
        [call(3, *(k for k in PRICES_KEYWORDS if k != "adjust"))],
    ),  # fmt: skip
    ("market_data.api", "effective_precedence", [call(3)]),
    ("market_data.api", "price_spans", [call(1, "store"), call(1, "store", "as_of")]),
    ("market_data.api", "PRICE_SPANS_SCHEMA", None),
    ("market_data.api", "ApiError", None),
    ("market_data.api", "MissingKeyError", None),  # built with one message (test below)
    ("market_data.api", "UnknownSourceError", None),
    ("market_data.api", "AmbiguousSourceError", None),
    ("market_data.api", "UnknownInstrumentError", [call(2)]),
    ("market_data.api", "NoDataError", None),
    ("market_data.api", "AmbiguousInstrumentError", [call(2)]),
    ("market_data.api", "Candidate", [call(7)]),
    # private helpers the MCP calls for an input's instrument_id (the API exports no resolver)
    ("market_data.api", "_resolve_inputs", [call(3), call(4)]),
    ("market_data.api", "_read", [call(3)]),
    ("market_data.api", "DEFAULT_LIVE_SOURCE", None),
    ("market_data.api", "LIVE_SOURCES", None),
    ("market_data.api", "DEFAULT_MIC", None),
    ("market_data.api", "LIVE_PREFIX", None),
    ("market_data.api", "LABEL_SCHEMES", None),
    ("market_data.api", "ACTION_OF_OTHER_SOURCE_DROPPED", None),
    ("market_data.api", "RAW_LIVE_SCHEMA", None),
    ("market_data.api", "RAW_SERVER_SCHEMA", None),
    ("market_data.api", "TOTAL_RETURN_LIVE_SCHEMA", None),
    ("market_data.api", "TOTAL_RETURN_SERVER_SCHEMA", None),
    ("market_data.api", "PriceHistory", None),
    ("market_data.api", "HISTORY_PRICES_SCHEMA", None),
    ("market_data.api", "HISTORY_ACTIONS_SCHEMA", None),
    ("market_data.api", "HISTORY_LEFT_OUT_SCHEMA", None),
    (
        "market_data.adapters.massive",
        "MassiveAdapter",
        [call(1, "sleep", "max_wait_s", "transport")],
    ),
    ("market_data.adapters.massive", "SOURCE_CODE", None),
    ("market_data.adapters.massive", "API_KEY_ENV", None),
    ("market_data.adapters.massive", "DEFAULT_MAX_WAIT_S", None),
    ("market_data.adapters.massive", "MassiveError", None),
    ("market_data.adapters.massive", "MassiveKeyError", None),
    (
        "market_data.adapters.tiingo",
        "TiingoAdapter",
        [call(1, "transport", "state_dir", "min_spacing_s", "sleep", "max_wait_s", "now")],
    ),  # fmt: skip,
    ("market_data.adapters.tiingo", "SOURCE_CODE", None),
    ("market_data.adapters.tiingo", "API_KEY_ENV", None),
    ("market_data.adapters.tiingo", "DEFAULT_MAX_WAIT_S", None),
    ("market_data.adapters.tiingo", "TiingoError", None),
    ("market_data.adapters.tiingo", "TiingoKeyError", None),
    ("market_data.adapters.tiingo", "TiingoQuotaError", None),
    ("market_data.etf_catalog", "CATALOG_CODE", None),
    ("market_data.etf_catalog", "CatalogEntry", None),
    ("market_data.etf_catalog", "load_catalog", [call(0), call(1), call(0, "code")]),
    ("market_data.etf_catalog", "CatalogInfo", None),
    ("market_data.etf_catalog", "catalog_info", [call(0), call(1)]),
    ("market_data.etf_catalog", "ExposureGroup", None),
    ("market_data.etf_catalog", "load_exposure_groups", [call(0), call(1)]),
    (
        "market_data.etf_catalog",
        "search_catalog",
        [call(0), call(1), call(1, "asset_class", "code")],
    ),
    (
        "market_data.profiles",
        "build_profiles",
        [
            call(
                1,
                "identifiers",
                "ncen",
                "series_classes",
                "company_ciks",
                "forms_by_cik",
                "figi_types",
                "first_sessions",
                "load_time",
            )
        ],
    ),  # fmt: skip
    ("market_data.profiles", "ProfileBuild", None),
    ("market_data.acceptance", "compare_distributions", [call(2), call(2, "tolerance")]),
]

# calls made on a public class's methods (the MCP's live adapters)
CLASS_CALLS = [
    ("market_data.adapters.massive", "MassiveAdapter", "from_env", call(0, "sleep", "max_wait_s")),
    ("market_data.adapters.massive", "MassiveAdapter", "close", call(1)),  # unbound: self
    ("market_data.adapters.tiingo", "TiingoAdapter", "from_env", call(0, "sleep", "max_wait_s")),
    ("market_data.adapters.tiingo", "TiingoAdapter", "close", call(1)),  # unbound: self
]
CONSTANTS = {
    ("market_data.api", "DEFAULT_LIVE_SOURCE"): "tiingo",
    ("market_data.api", "LIVE_SOURCES"): ("tiingo", "massive"),
    ("market_data.api", "DEFAULT_MIC"): "XNYS",
    ("market_data.api", "LIVE_PREFIX"): "live:",
    ("market_data.adapters.massive", "SOURCE_CODE"): "massive",
    ("market_data.adapters.massive", "API_KEY_ENV"): "MASSIVE_API_KEY",
    ("market_data.adapters.tiingo", "SOURCE_CODE"): "tiingo",
    ("market_data.adapters.tiingo", "API_KEY_ENV"): "TIINGO_API_KEY",
    ("market_data.etf_catalog", "CATALOG_CODE"): "mof_etf_v1",
}
ERRORS = {
    "ApiError": "ApiError",
    "MissingKeyError": "ApiError",
    "UnknownSourceError": "ApiError",
    "AmbiguousSourceError": "ApiError",
    "UnknownInstrumentError": "ApiError",
    "NoDataError": "ApiError",
    "AmbiguousInstrumentError": "ApiError",
}
COMMANDS = {
    "load-history",
    "declare",
    "fetch",
    "map",
    "build",
    "index-reference",
    "profiles",
    "compositions",
    "report",
    "daily",
    "repair",
}
ENTRY_POINTS = {
    "market_data.adapters": {"massive": "market_data.adapters.massive:adapter",
                             "tiingo": "market_data.adapters.tiingo:adapter"},
    "open_data_store.sources": {"market_data": "market_data.sources:sources"},
}  # fmt: skip
# the names the NAS stack sets (nas-stacks stacks/market-data compose.yaml and .env); the store's
# own (OPEN_DATA_STORE_*) belong to open-data-store
ENVIRONMENT = (
    "DAILY_CRON",
    "MASSIVE_API_KEY",
    "TIINGO_API_KEY",
    "OPENFIGI_API_KEY",
    "NTFY_URL",
    "MOF_MARKET_ADAPTERS",
    "MOF_MARKET_ARCHIVE",
    "MOF_MARKET_REPORTS",
    "MOF_MARKET_STATE_DIR",
    "MOF_MARKET_EXCEPTIONS",
    "MOF_MARKET_MANUAL_MAPPING",
    "MOF_DAILY_PRICE_PRECEDENCE",
    "MOF_DAILY_SNAPSHOT_PRECEDENCE",
    "MOF_DAILY_PUBLICATION_DELAY_MIN",
)

_IDS = [f"{m}.{n}" for m, n, _ in PUBLIC]


def _resolve(module: str, name: str):
    return getattr(importlib.import_module(module), name)


@pytest.mark.parametrize(("module", "name", "calls"), PUBLIC, ids=_IDS)
def test_every_public_name_imports(module, name, calls):
    assert hasattr(importlib.import_module(module), name), f"{module}.{name}"


@pytest.mark.parametrize(
    ("module", "name", "calls"),
    [p for p in PUBLIC if p[2] is not None],
    ids=[i for i, p in zip(_IDS, PUBLIC, strict=True) if p[2] is not None],
)
def test_signatures_accept_the_calls(module, name, calls):
    # bind, not bind_partial: a new required parameter would break the calls too
    sig = inspect.signature(_resolve(module, name))
    for positional, keywords in calls:
        sig.bind(*[object()] * positional, **{k: object() for k in keywords})


@pytest.mark.parametrize(("module", "name", "method", "calls"), CLASS_CALLS)
def test_class_methods_accept_the_calls(module, name, method, calls):
    sig = inspect.signature(getattr(_resolve(module, name), method))
    positional, keywords = calls
    sig.bind(*[object()] * positional, **{k: object() for k in keywords})


def test_from_env_builds_with_the_mcp_keywords():
    from market_data.adapters.massive import MassiveAdapter
    from market_data.adapters.tiingo import TiingoAdapter

    for cls, env in ((MassiveAdapter, "MASSIVE_API_KEY"), (TiingoAdapter, "TIINGO_API_KEY")):
        adapter = cls.from_env({env: "k"}, sleep=lambda s: None, max_wait_s=7.0)
        assert adapter.max_wait_s == 7.0, cls.__name__
        adapter.close()


def test_massive_adapter_has_max_history_days():
    from market_data.adapters.massive import MassiveAdapter

    days = MassiveAdapter("k").max_history_days  # the MCP refuses older starts up front
    assert days is None or (isinstance(days, int) and not isinstance(days, bool))
    assert MassiveAdapter("k", max_history_days=None).max_history_days is None


def test_version_has_the_shape_the_mcp_parses():
    import market_data

    assert re.match(r"(\d+)\.(\d+)\.(\d+)", market_data.__version__)


def test_error_attributes_the_mcp_reads():
    from datetime import date

    from market_data import api

    assert api.UnknownInstrumentError(["X"], "gone").inputs == ("X",)
    assert api.NoDataError("none", ["X"]).inputs == ("X",)
    assert api.UnknownSourceError(["s"]).codes == ("s",)
    assert api.AmbiguousSourceError(["b", "a"]).codes == ("a", "b")
    assert isinstance(api.MissingKeyError("no key"), api.ApiError)
    cand = api.Candidate(
        "mof:a", ("SAME LN",), "First Co", "GB0000000001", None, date(2000, 1, 3), None
    )
    err = api.AmbiguousInstrumentError(["SAME"], {"SAME": [cand]})
    assert err.inputs == ("SAME",) and err.candidates == {"SAME": (cand,)}
    assert "SAME LN" in cand.describe() and "First Co" in cand.describe()


def test_output_columns_the_mcp_reads():
    from market_data import api

    for schema in (api.RAW_LIVE_SCHEMA, api.RAW_SERVER_SCHEMA):
        assert {"instrument_id", "session_date", "close", "source_code"} <= set(schema.names)
    for schema in (api.TOTAL_RETURN_LIVE_SCHEMA, api.TOTAL_RETURN_SERVER_SCHEMA):
        assert {"instrument_id", "session_date", "tr_index"} <= set(schema.names)
    for schema in (api.RAW_LIVE_SCHEMA, api.TOTAL_RETURN_LIVE_SCHEMA):
        assert "input" in schema.names


def test_price_history_fields_and_columns():
    from dataclasses import fields

    from market_data import api

    assert [f.name for f in fields(api.PriceHistory)] == [
        "prices",
        "actions",
        "left_out",
        "missing",
    ]
    key = ["instrument_id", "input"]
    assert api.HISTORY_PRICES_SCHEMA.names == [
        *key, "session_date", "close", "currency", "source_code", "known_at", "repaired_at",
    ]  # fmt: skip
    assert api.HISTORY_ACTIONS_SCHEMA.names == [
        *key, "ex_date", "kind", "value", "currency", "source_code", "known_at", "amount_basis",
        "repaired_at",
    ]  # fmt: skip
    assert api.HISTORY_LEFT_OUT_SCHEMA.names == [
        *key, "ex_date", "action_type", "source_code", "reason", "repaired_at",
    ]  # fmt: skip


def _live(code: str, status: int, headers: dict | None = None):
    """``api.prices`` through a live adapter whose source answers ``status`` (as the MCP calls)."""
    from datetime import UTC, date, datetime

    from market_data import api
    from market_data.adapters.massive import MassiveAdapter
    from market_data.adapters.tiingo import TiingoAdapter

    now = datetime(2026, 12, 12, 12, tzinfo=UTC)
    transport = httpx.MockTransport(
        lambda r: httpx.Response(status, headers=headers or {}, json={"status": "NOT_AUTHORIZED"})
    )
    if code == "massive":
        adapter = MassiveAdapter("k", transport=transport, sleep=lambda s: None, max_wait_s=5,
                                 now=lambda: now, max_history_days=None)  # fmt: skip
    else:
        adapter = TiingoAdapter("k", transport=transport, state_dir=None, min_spacing_s=0,
                                sleep=lambda s: None, max_wait_s=5, now=lambda: now)  # fmt: skip
    return api.prices(["AAPL"], date(2026, 12, 1), date(2026, 12, 4), source=code, adapter=adapter)


def test_messages_the_mcp_matches():
    from market_data.adapters import massive, tiingo

    with pytest.raises(massive.MassiveKeyError) as refused:
        _live("massive", 403)
    assert str(refused.value).startswith("Massive answered HTTP 403")
    with pytest.raises(tiingo.TiingoKeyError):
        _live("tiingo", 403)
    # the MCP's _ADAPTER_WAIT pattern
    wait = re.compile(r"asked to wait ([0-9]+(?:\.[0-9]+)?(?:e[+-]?[0-9]+)?) s, beyond max_wait_s")
    for code, error in (("massive", massive.MassiveError), ("tiingo", tiingo.TiingoError)):
        with pytest.raises(error) as slow:
            _live(code, 429, {"Retry-After": "1000"})
        assert wait.search(str(slow.value)), code


@pytest.mark.parametrize(
    ("key", "value"), CONSTANTS.items(), ids=[f"{m}.{n}" for m, n in CONSTANTS]
)
def test_constant_values(key, value):
    assert _resolve(*key) == value


def test_default_max_waits_are_numbers():
    for module in ("market_data.adapters.massive", "market_data.adapters.tiingo"):
        wait = _resolve(module, "DEFAULT_MAX_WAIT_S")
        assert isinstance(wait, int | float) and not isinstance(wait, bool) and wait > 0


@pytest.mark.parametrize("name", ERRORS)
def test_api_errors_keep_their_base(name):
    from market_data import api

    assert issubclass(getattr(api, name), getattr(api, ERRORS[name]))
    assert issubclass(api.ApiError, ValueError)


def test_adapter_errors_keep_their_base():
    from market_data.adapters import massive, tiingo

    assert issubclass(massive.MassiveKeyError, massive.MassiveError)
    assert issubclass(tiingo.TiingoKeyError, tiingo.TiingoError)
    assert issubclass(tiingo.TiingoQuotaError, tiingo.TiingoError)


OUTSIDE_ALL = {"Candidate", "_resolve_inputs", "_read"}  # public through their users, not __all__


def test_api_all_is_in_the_table():
    from market_data import api

    listed = {n for m, n, _ in PUBLIC if m == "market_data.api"}
    assert set(api.__all__) == listed - OUTSIDE_ALL


def test_commands():
    parser = cli._parser()
    action = next(a for a in parser._actions if a.dest == "command")
    assert set(action.choices) == COMMANDS


def test_entry_points():
    for group, expected in ENTRY_POINTS.items():
        found = {ep.name: ep for ep in entry_points(group=group)}
        assert {k: found[k].value for k in expected if k in found} == expected, group
        for name in expected:
            assert callable(found[name].load()), name


@pytest.mark.parametrize("name", ENVIRONMENT)
def test_environment_names_are_read(name):
    # a quoted name in the package, or a shell expansion in the image's entrypoint
    quoted = re.compile(rf"[\"']{name}[\"']")
    in_src = any(quoted.search(p.read_text(encoding="utf-8")) for p in (ROOT / "src").rglob("*.py"))
    entry = (ROOT / "docker" / "entrypoint.sh").read_text(encoding="utf-8")
    assert in_src or re.search(rf"\$\{{?{name}\b", entry), name


def test_image_runs_the_nightly_job():
    # no arguments: the crontab runs `market-data daily --write` at DAILY_CRON
    entry = (ROOT / "docker" / "entrypoint.sh").read_text(encoding="utf-8")
    assert "market-data daily --write" in entry


def _documented() -> list[tuple[str, str]]:
    rows = re.findall(r"^\| `([\w.]+)` \| `(\w+)` \|", DOC.read_text(encoding="utf-8"), re.M)
    assert rows, "no table rows parsed from PUBLIC_API.md"
    return rows


def test_list_matches_public_api_md():
    documented = _documented()
    assert len(documented) == len(set(documented)), "a name is listed twice in PUBLIC_API.md"
    assert sorted(documented) == sorted((m, n) for m, n, _ in PUBLIC)


def test_doc_names_commands_and_environment():
    text = DOC.read_text(encoding="utf-8")
    for word in (*COMMANDS, *ENVIRONMENT, *ENTRY_POINTS):
        assert f"`{word}`" in text, word
