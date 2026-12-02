"""``market-data daily``: job lock, ``--check``, exit codes (fake transports, file catalogue)."""

from __future__ import annotations

import fcntl
from pathlib import Path

import pytest

from market_data.cli import EXIT_DEGRADED, EXIT_ERROR, EXIT_OK, main
from market_data.daily import run as run_module
from market_data.daily.run import check

pytestmark = pytest.mark.usefixtures("no_network")

SECRET = "synthetic-secret-value-0123"


@pytest.fixture
def wired(daily_world, monkeypatch):
    """The CLI's production deps replaced by the world's fakes."""
    w = daily_world
    monkeypatch.setenv("MOF_DAILY_VERDICT_INDICES", "IDX1")
    monkeypatch.setattr(
        run_module.DailyDeps, "from_env", classmethod(lambda cls, env=None: w.deps())
    )
    return w


def _hold(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fh = open(path, "w")  # noqa: SIM115
    fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    return fh


def test_job_lock_busy(wired, capsys):
    w = wired
    w.catch_up(w.cal.due[-2])
    held = _hold(w.paths["reports"] / ".daily.lock")
    try:
        assert main(["daily", "--write"]) == EXIT_ERROR
    finally:
        held.close()
    assert "another daily run is active" in capsys.readouterr().err
    assert w.massive.requests == [] and not w.landed() and w.reports() == []


def test_write_then_lock_released(wired, capsys):
    w = wired
    w.catch_up(w.cal.due[-2])
    assert main(["daily", "--write"]) == EXIT_OK
    assert "daily: ok" in capsys.readouterr().out
    assert main(["daily", "--write"]) == EXIT_OK  # the lock was released


def test_dry_run_prints_one_line(wired, capsys):
    w = wired
    w.catch_up(w.cal.due[-2])
    capsys.readouterr()
    assert main(["daily"]) == EXIT_OK
    out = capsys.readouterr().out.strip().splitlines()
    assert len(out) == 1 and "(dry run)" in out[0]
    assert w.massive.requests == [] and w.reports() == []


def test_allow_degraded(wired):
    w = wired
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    w.tiingo.unknown = {"DDD"}
    assert main(["daily", "--write"]) == EXIT_DEGRADED
    assert main(["daily", "--write", "--allow-degraded"]) == EXIT_OK  # second run: still degraded


def test_bad_config_is_a_usage_error(wired, monkeypatch, capsys):
    monkeypatch.setenv("MOF_DAILY_MAX_CATCHUP_SESSIONS", "zero")
    assert main(["daily"]) == EXIT_ERROR
    err = capsys.readouterr().err
    assert "MOF_DAILY_MAX_CATCHUP_SESSIONS" in err and "zero" not in err


def test_check_reports_missing_key_by_name_only(wired, monkeypatch, capsys):
    w = wired
    w.catch_up(w.cal.due[-2])
    monkeypatch.setenv("TIINGO_API_KEY", SECRET)
    problems = check(w.config(), w.deps())
    assert any("MASSIVE_API_KEY" in p for p in problems)
    assert not any("TIINGO_API_KEY" in p for p in problems)
    assert SECRET not in " ".join(problems)
    capsys.readouterr()
    assert main(["daily", "--check"]) == EXIT_ERROR
    out = capsys.readouterr()
    assert "MASSIVE_API_KEY" in out.out and SECRET not in out.out + out.err
    assert "note: MOF_MARKET_MANUAL_MAPPING not set" in out.out  # information, not a problem


def test_check_passes(wired, monkeypatch):
    w = wired
    w.catch_up(w.cal.due[-2])
    monkeypatch.setenv("TIINGO_API_KEY", SECRET)
    monkeypatch.setenv("MASSIVE_API_KEY", SECRET)
    assert check(w.config(), w.deps()) == []


def test_check_exceptions_file_problems(wired, monkeypatch, tmp_path):
    w = wired
    w.catch_up(w.cal.due[-2])
    monkeypatch.setenv("TIINGO_API_KEY", SECRET)
    monkeypatch.setenv("MASSIVE_API_KEY", SECRET)
    missing = tmp_path / "nope.csv"
    problems = check(w.config(exceptions_path=missing), w.deps())
    assert problems == ["exceptions file: unreadable (FileNotFoundError)"]
    bad = tmp_path / "bad.csv"
    bad.write_text("instrument_id,private-cell-text\n")
    problems = check(w.config(exceptions_path=bad), w.deps())
    assert problems and all(p.startswith("exceptions file: ") for p in problems)
    assert "private-cell-text" not in " ".join(problems)


def test_check_precondition_and_fingerprints(daily_world, monkeypatch):
    w = daily_world  # no Massive catch-up: no Massive mapping published
    monkeypatch.setenv("TIINGO_API_KEY", SECRET)
    monkeypatch.setenv("MASSIVE_API_KEY", SECRET)
    problems = check(w.config(), w.deps())
    assert any("catch-up" in p for p in problems)


def test_check_guards_the_adapter_and_notes_differs(wired, monkeypatch, capsys):
    from market_data.daily import _steps
    from market_data.daily.publish import FingerprintCheck

    w = wired
    w.catch_up(w.cal.due[-2])
    monkeypatch.setenv("TIINGO_API_KEY", SECRET)
    monkeypatch.setenv("MASSIVE_API_KEY", SECRET)

    def broken():
        raise OSError("synthetic /private/path")

    notes: list[str] = []
    problems = check(w.config(), w.deps(massive=broken), notes=notes)
    assert problems == ["daily-source adapter: unavailable (OSError)"]
    monkeypatch.setattr(
        _steps, "fingerprint_mismatches", lambda store: FingerprintCheck(differs=["prices_v1"])
    )
    capsys.readouterr()
    assert main(["daily", "--check"]) == EXIT_OK  # information only
    out = capsys.readouterr().out
    assert "note: contract fingerprints differ" in out and "prices_v1" in out
