"""docs/PUBLIC_API.md names only importable names."""

import importlib
import re
from pathlib import Path

DOC = Path(__file__).resolve().parents[1] / "docs" / "PUBLIC_API.md"


def test_every_listed_name_imports():
    names = re.findall(r"^- `(market_data(?:\.\w+)+)`", DOC.read_text(encoding="utf-8"), re.M)
    assert {"market_data.etf_catalog.load_catalog", "market_data.profiles.build_profiles"} <= set(
        names
    )
    for dotted in names:
        module, _, attr = dotted.rpartition(".")
        assert hasattr(importlib.import_module(module), attr), dotted
