from datetime import timedelta
from pathlib import Path

import pytest

from market_data.daily.config import ConfigError, DailyConfig


def test_defaults_match_spec():
    c = DailyConfig.from_env({})
    assert c.publication_delay == timedelta(minutes=360)
    assert c.publication_grace_sessions == 1
    assert c.max_catchup_sessions == 20
    assert (c.actions_lookback_days, c.actions_lookahead_days) == (10, 30)
    assert c.symbols_max_age_days == 7
    assert c.openfigi_max_jobs == 100
    assert c.max_batch_rows == 500_000
    assert c.gap_retry_sessions == 10
    assert c.tiingo_max_symbols_per_run == 25
    assert c.tiingo_monthly_reserve == 100
    assert c.verdict_universe == frozenset({"indices", "catalog"})
    assert c.verdict_indices == ("SPX", "NDX")
    assert c.price_precedence == ()
    assert c.snapshot_precedence == ()
    assert c.max_snapshot_age_days == 35
    assert c.jump_threshold == 0.5
    assert c.junction_max_gap == 0.25
    assert (c.publish_lock_retries, c.publish_lock_wait_s) == (6, 300.0)
    assert c.dump_retention_days == 30
    assert c.ntfy_max_names == 5
    assert c.exceptions_path is None
    assert c.ntfy_url is None


def test_env_overrides():
    env = {
        "MOF_DAILY_PUBLICATION_DELAY_MIN": "30",
        "MOF_DAILY_PUBLICATION_GRACE_SESSIONS": "2",
        "MOF_DAILY_MAX_CATCHUP_SESSIONS": "5",
        "MOF_DAILY_ACTIONS_LOOKBACK_DAYS": "3",
        "MOF_DAILY_ACTIONS_LOOKAHEAD_DAYS": "4",
        "MOF_DAILY_SYMBOLS_MAX_AGE_DAYS": "2",
        "MOF_DAILY_OPENFIGI_MAX_JOBS": "7",
        "MOF_DAILY_MAX_BATCH_ROWS": "1000",
        "MOF_DAILY_GAP_RETRY_SESSIONS": "3",
        "MOF_DAILY_TIINGO_MAX_SYMBOLS": "9",
        "MOF_DAILY_TIINGO_MONTHLY_RESERVE": "50",
        "MOF_DAILY_VERDICT_UNIVERSE": "all_mapped",
        "MOF_DAILY_VERDICT_INDICES": "AAA  BBB CCC",
        "MOF_DAILY_PRICE_PRECEDENCE": "tiingo massive",
        "MOF_DAILY_SNAPSHOT_PRECEDENCE": "a b",
        "MOF_DAILY_MAX_SNAPSHOT_AGE_DAYS": "44",
        "MOF_DAILY_JUMP_THRESHOLD": "0.7",
        "MOF_DAILY_JUNCTION_MAX_GAP": "0.1",
        "MOF_DAILY_PUBLISH_LOCK_RETRIES": "0",
        "MOF_DAILY_PUBLISH_LOCK_WAIT_S": "1.5",
        "MOF_DAILY_DUMP_RETENTION_DAYS": "9",
        "MOF_DAILY_NTFY_MAX_NAMES": "0",
        "MOF_MARKET_EXCEPTIONS": "/some/exceptions.yaml",
        "NTFY_URL": "https://ntfy.invalid/topic",
    }
    c = DailyConfig.from_env(env)
    assert c.publication_delay == timedelta(minutes=30)
    assert c.publication_grace_sessions == 2
    assert c.max_catchup_sessions == 5
    assert (c.actions_lookback_days, c.actions_lookahead_days) == (3, 4)
    assert c.symbols_max_age_days == 2
    assert c.openfigi_max_jobs == 7
    assert c.max_batch_rows == 1000
    assert c.gap_retry_sessions == 3
    assert c.tiingo_max_symbols_per_run == 9
    assert c.tiingo_monthly_reserve == 50
    assert c.verdict_universe == frozenset({"all_mapped"})
    assert c.verdict_indices == ("AAA", "BBB", "CCC")
    assert c.price_precedence == ("tiingo", "massive")
    assert c.snapshot_precedence == ("a", "b")
    assert c.max_snapshot_age_days == 44
    assert c.jump_threshold == 0.7
    assert c.junction_max_gap == 0.1
    assert (c.publish_lock_retries, c.publish_lock_wait_s) == (0, 1.5)
    assert c.dump_retention_days == 9
    assert c.ntfy_max_names == 0
    assert c.exceptions_path == Path("/some/exceptions.yaml")
    assert c.ntfy_url == "https://ntfy.invalid/topic"


def test_bad_values_listed_together():
    env = {
        "MOF_DAILY_MAX_CATCHUP_SESSIONS": "0",
        "MOF_DAILY_JUMP_THRESHOLD": "secret-looking-junk",
        "MOF_DAILY_VERDICT_UNIVERSE": "everything",
        "MOF_DAILY_VERDICT_INDICES": "   ",
    }
    with pytest.raises(ConfigError) as ei:
        DailyConfig.from_env(env)
    msg = str(ei.value)
    for name in (
        "MOF_DAILY_MAX_CATCHUP_SESSIONS",
        "MOF_DAILY_JUMP_THRESHOLD",
        "MOF_DAILY_VERDICT_UNIVERSE",
        "MOF_DAILY_VERDICT_INDICES",
    ):
        assert name in msg
    assert "secret-looking-junk" not in msg
    assert "everything" not in msg
    assert isinstance(ei.value, ValueError)


def test_snapshot_age_must_be_below_recipe_staleness():
    with pytest.raises(ConfigError, match="MOF_DAILY_MAX_SNAPSHOT_AGE_DAYS"):
        DailyConfig.from_env({"MOF_DAILY_MAX_SNAPSHOT_AGE_DAYS": "45"})
    with pytest.raises(ConfigError, match="MOF_DAILY_MAX_SNAPSHOT_AGE_DAYS"):
        DailyConfig.from_env({"MOF_DAILY_MAX_SNAPSHOT_AGE_DAYS": "0"})


def test_other_bounds():
    for name, value in [
        ("MOF_DAILY_TIINGO_MONTHLY_RESERVE", "501"),
        ("MOF_DAILY_PUBLISH_LOCK_WAIT_S", "0"),
        ("MOF_DAILY_PUBLICATION_DELAY_MIN", "-1"),
        ("MOF_DAILY_PUBLICATION_DELAY_MIN", "9" * 30),
        ("MOF_DAILY_JUNCTION_MAX_GAP", "nan"),
        ("MOF_DAILY_MAX_BATCH_ROWS", "1.5"),
    ]:
        with pytest.raises(ConfigError, match=name):
            DailyConfig.from_env({name: value})


def test_overflow_reported_with_other_bad_vars():
    env = {"MOF_DAILY_PUBLICATION_DELAY_MIN": "9" * 30, "MOF_DAILY_MAX_BATCH_ROWS": "0"}
    with pytest.raises(ConfigError) as ei:
        DailyConfig.from_env(env)
    assert "MOF_DAILY_PUBLICATION_DELAY_MIN" in str(ei.value)
    assert "MOF_DAILY_MAX_BATCH_ROWS" in str(ei.value)


def test_ntfy_url_never_in_repr():
    url = "https://ntfy.invalid/very-private-topic"
    c = DailyConfig.from_env({"NTFY_URL": url})
    assert url not in repr(c)
    assert url not in str(c)
    assert "ntfy_url=<set>" in repr(c)
    assert "ntfy_url=<unset>" in repr(DailyConfig.from_env({}))
