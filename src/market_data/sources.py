"""Sources this package registers under the ``open_data_store.sources`` entry point.

The flags (``redistribution``, ``public_display``, ``ml_training``) describe each provider's
terms for the operator and for the open-data-store licence report. They are descriptive, never
enforced: no code path drops, hides or refuses a row because of a flag. ``None`` means the
terms do not state the point (or the operator decides). Choosing a source stays the caller's
(``source=``, ``precedence=``).
"""

from open_data_store.sources import SourceInfo

__all__ = ["sources"]


def sources() -> list[SourceInfo]:
    return [
        SourceInfo(
            code="massive",
            licence="Massive market data terms of service; personal use, no redistribution",
            terms_url="https://massive.com/legal/market-data-terms-of-service",
            attribution="",
            redistribution=False,
            public_display=False,
            ml_training=False,
        ),
        SourceInfo(
            code="tiingo",
            # TODO: verify the terms URL and the redistribution terms before the first fetch.
            licence="Tiingo terms of service; personal use, no redistribution",
            terms_url="https://www.tiingo.com/about/terms",
            attribution="",
            redistribution=False,
            public_display=False,
            ml_training=False,
        ),
        SourceInfo(
            code="openfigi",
            licence="OpenFIGI terms of service",
            terms_url="https://www.openfigi.com/docs/terms-of-service",
            attribution="OpenFIGI",
            redistribution=True,
            public_display=True,
        ),
        SourceInfo(
            code="manual",
            licence="operator's reviewed mapping",
            terms_url="",
            attribution="",
            origin="operator",
        ),
        SourceInfo(
            code="sec",
            licence="SEC EDGAR public data",
            terms_url="https://www.sec.gov/privacy",
            attribution="SEC EDGAR",
            redistribution=True,
            public_display=True,
        ),
        # ``profiles``: the reviewed public ETF catalogue file (chantier 6)
        SourceInfo(
            code="mof_catalog",
            licence="MIT, MyOpenFund catalogue file (public facts)",
            terms_url="https://github.com/MyOpenFund/market-data",
            attribution="MyOpenFund",
            redistribution=True,
            public_display=True,
            origin="operator",
        ),
        # ``index-reference``: the rule-derived review calendar and the confirmed public changes
        SourceInfo(
            code="index_rules",
            licence="public index methodology",
            terms_url="",
            attribution="",
            origin="operator",
        ),
        SourceInfo(
            code="index_public",
            licence="CC BY-SA 4.0, Wikipedia contributors; index provider notices",
            terms_url="https://creativecommons.org/licenses/by-sa/4.0/",
            attribution="Wikipedia contributors; index provider notices",
            origin="operator",
        ),
        # ``compositions``: index members and dated changes read from Wikipedia (chantier 7)
        SourceInfo(
            code="wikipedia",
            licence="CC BY-SA 4.0",
            terms_url="https://creativecommons.org/licenses/by-sa/4.0/",
            attribution="Wikipedia contributors",
            redistribution=True,
            public_display=True,
            origin="operator",
        ),
    ]
