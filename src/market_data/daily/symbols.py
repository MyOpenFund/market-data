"""The fallback source's symbol spelling (a leaf module: no adapter import)."""

from __future__ import annotations


def tiingo_symbol(ticker: str) -> str:
    """The fallback source's spelling of a plain ticker: ``.`` and ``/`` become ``-``, upper-case,
    nothing else."""
    return ticker.replace(".", "-").replace("/", "-").upper()
