"""No licence gate under src/: flags are descriptive, nothing filters rows by them."""

from __future__ import annotations

import re
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src"
GATE = re.compile(
    r"private_history|restricted_codes|allowed_restricted|filter_sources"
    r"|RestrictedSourceError|access=\"restricted\""
)


# The daily job's parameter module names "private_history" as a source label in its default
# precedence lists; it is a data-source name there, not a gate (nothing filters rows by it).
ALLOWED_LABEL = {"market_data/daily/config.py": "private_history"}


def test_no_gate_words_in_src():
    hits = [
        f"{p.relative_to(SRC)}:{n}"
        for p in SRC.rglob("*.py")
        for n, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1)
        if GATE.search(line.replace(ALLOWED_LABEL.get(p.relative_to(SRC).as_posix(), "\0"), ""))
    ]
    assert hits == []
