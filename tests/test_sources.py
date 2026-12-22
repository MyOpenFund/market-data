from market_data.sources import sources


def _by_code():
    return {s.code: s for s in sources()}


def test_shipped_declarations():
    declared = _by_code()
    assert set(declared) == {
        "massive",
        "tiingo",
        "openfigi",
        "sec",
        "manual",
        "index_rules",
        "index_public",
        "mof_catalog",
        "wikipedia",
    }
    for code in ("massive", "tiingo"):
        s = declared[code]
        assert (s.redistribution, s.public_display, s.ml_training) == (False, False, False)
        assert s.origin == "adapter"
    for code in ("openfigi", "sec"):
        s = declared[code]
        assert (s.redistribution, s.public_display, s.ml_training) == (True, True, None)
        assert s.origin == "adapter"
    manual = declared["manual"]
    assert manual.origin == "operator"
    assert manual.licence == "operator's reviewed mapping"
    assert (manual.redistribution, manual.public_display, manual.ml_training) == (None, None, None)


def test_no_private_history_declared():
    assert "private_history" not in _by_code()


def test_index_reference_declarations():
    declared = _by_code()
    rules, public = declared["index_rules"], declared["index_public"]
    assert rules.licence == "public index methodology"
    assert public.licence == "CC BY-SA 4.0, Wikipedia contributors; index provider notices"
    assert "Wikipedia contributors" in public.attribution
    assert rules.origin == public.origin == "operator"


def test_wikipedia_declared():
    s = _by_code()["wikipedia"]
    assert (s.licence, s.attribution) == ("CC BY-SA 4.0", "Wikipedia contributors")
    assert s.terms_url == "https://creativecommons.org/licenses/by-sa/4.0/"
    assert s.origin == "operator"
    assert (s.redistribution, s.public_display, s.ml_training) == (True, True, None)
