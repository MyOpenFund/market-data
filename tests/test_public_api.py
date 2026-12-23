"""The public surface of market-data (docs/PUBLIC_API.md) stays importable and keeps accepting the
calls its users make, so a refactor that would break myopenfund-mcp, a notebook or the NAS stack
fails here.

``PUBLIC`` holds ``(module, name, calls)``: ``calls`` lists, per call, the number of positional
arguments and the keyword names a user passes (myopenfund-mcp ``a17096f``, ``src/`` and
``tests/``; the notebook API's documented signature), or None for a name only imported (a
constant, an exception, a schema). A class's calls are checked against the class itself (its
``__init__``); ``CLASS_CALLS`` holds the calls made on a class's methods."""

from __future__ import annotations

import importlib
import inspect
import re
from importlib.metadata import entry_points
from pathlib import Path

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
    ("market_data.api", "effective_precedence", [call(3)]),
    ("market_data.api", "ApiError", None),
    ("market_data.api", "MissingKeyError", None),
    ("market_data.api", "UnknownSourceError", None),
    ("market_data.api", "AmbiguousSourceError", None),
    ("market_data.api", "UnknownInstrumentError", None),
    ("market_data.api", "NoDataError", None),
    ("market_data.api", "AmbiguousInstrumentError", None),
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
    ("market_data.adapters.tiingo", "TiingoAdapter", [call(1, "sleep", "max_wait_s", "transport")]),
    ("market_data.adapters.tiingo", "SOURCE_CODE", None),
    ("market_data.adapters.tiingo", "API_KEY_ENV", None),
    ("market_data.adapters.tiingo", "DEFAULT_MAX_WAIT_S", None),
    ("market_data.adapters.tiingo", "TiingoError", None),
    ("market_data.adapters.tiingo", "TiingoKeyError", None),
    ("market_data.adapters.tiingo", "TiingoQuotaError", None),
    ("market_data.etf_catalog", "CATALOG_CODE", None),
    ("market_data.etf_catalog", "CatalogEntry", None),
    ("market_data.etf_catalog", "load_catalog", [call(0), call(1), call(0, "code")]),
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
}
ENTRY_POINTS = {
    "market_data.adapters": {"massive": "market_data.adapters.massive:adapter",
                             "tiingo": "market_data.adapters.tiingo:adapter"},
    "open_data_store.sources": {"market_data": "market_data.sources:sources"},
}  # fmt: skip
# the names the NAS stack sets (nas-stacks stacks/market-data compose.yaml and .env)
ENVIRONMENT = (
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


def test_from_env_keyword_arguments_reach_the_constructor():
    # from_env(**kw) forwards: the keywords the MCP passes must be constructor parameters
    for module, name in (("market_data.adapters.massive", "MassiveAdapter"),
                         ("market_data.adapters.tiingo", "TiingoAdapter")):  # fmt: skip
        params = inspect.signature(_resolve(module, name)).parameters
        assert {"sleep", "max_wait_s"} <= set(params), name


def test_massive_adapter_has_max_history_days():
    from market_data.adapters.massive import MassiveAdapter

    assert MassiveAdapter("k").max_history_days == 730  # the MCP refuses older starts up front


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


def test_api_all_is_in_the_table():
    from market_data import api

    listed = {n for m, n, _ in PUBLIC if m == "market_data.api"}
    assert set(api.__all__) == listed


def test_commands():
    parser = cli._parser()
    action = next(a for a in parser._actions if a.dest == "command")
    assert set(action.choices) == COMMANDS


def test_entry_points():
    for group, expected in ENTRY_POINTS.items():
        found = {ep.name: ep.value for ep in entry_points(group=group)}
        assert {k: found.get(k) for k in expected} == expected, group


@pytest.mark.parametrize("name", ENVIRONMENT)
def test_environment_names_are_read(name):
    quoted = re.compile(rf"[\"']{name}[\"']")
    assert any(
        quoted.search(p.read_text(encoding="utf-8")) for p in (ROOT / "src").rglob("*.py")
    ), name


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
