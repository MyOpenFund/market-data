"""One shared test for private-symbol tokens inside any text (report and notification)."""

from __future__ import annotations

import re

from market_data.tokens import _HEX_CHARS, TOKEN_PREFIX

__all__ = ["contains_token"]

# A token anywhere in the text, not preceded by an alphanumeric (so ``x,t_...`` and ``a t_...``
# count, while a word merely ending in the prefix does not). Longer hex runs still match.
_TOKEN = re.compile(rf"(?<![0-9A-Za-z]){re.escape(TOKEN_PREFIX)}[0-9a-f]{{{_HEX_CHARS}}}")


def contains_token(text: str) -> bool:
    return _TOKEN.search(text) is not None
