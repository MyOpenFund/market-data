"""``market-data daily``: job lock, ``--check``, exit codes (fake transports, file catalogue)."""

from __future__ import annotations

import dataclasses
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


def test_allow_degraded_keeps_a_report_write_failure(wired, monkeypatch):
    w = wired
    w.catch_up(w.cal.due[-2])
    w.massive.absent = {"DDD": w.cal.due[-1]}
    w.tiingo.unknown = {"DDD"}

    def unwritable(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(run_module, "write_daily_report", unwritable)
    # the verdict says degraded, but the run's record is lost: an error, never masked
    assert main(["daily", "--write", "--allow-degraded"]) == EXIT_ERROR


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


def test_check_reports_an_unset_ntfy_url(wired, monkeypatch, capsys):
    w = wired
    w.catch_up(w.cal.due[-2])
    monkeypatch.setenv("TIINGO_API_KEY", SECRET)
    monkeypatch.setenv("MASSIVE_API_KEY", SECRET)
    # optional (no notification), but every run is then silent: information, not a problem
    notes: list[str] = []
    problems = check(dataclasses.replace(w.config(), ntfy_url=None), w.deps(), notes=notes)
    assert problems == [] and "NTFY_URL not set (every run is silent)" in notes
    capsys.readouterr()
    assert main(["daily", "--check"]) == EXIT_OK  # the environment leaves it unset
    assert "note: NTFY_URL not set (every run is silent)" in capsys.readouterr().out
    monkeypatch.setenv("NTFY_URL", URL)
    assert main(["daily", "--check"]) == EXIT_OK
    out = capsys.readouterr().out
    assert "NTFY_URL not set" not in out and URL not in out  # a secret: never printed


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


# --- failures outside the run: a best-effort urgent alert under --write ---------------------------

URL = "https://ntfy.invalid/synthetic-cli-topic"


def _record_sends(monkeypatch) -> list[tuple]:
    sent: list[tuple] = []

    def record(url, title, body, priority, *, client=None):
        sent.append((url, title, body, priority))
        return "sent"

    monkeypatch.setattr(run_module, "send_ntfy", record)
    return sent


def test_config_error_under_write_alerts_from_the_raw_env(wired, monkeypatch, capsys):
    sent = _record_sends(monkeypatch)
    monkeypatch.setenv("NTFY_URL", URL)
    monkeypatch.setenv("MOF_DAILY_MAX_CATCHUP_SESSIONS", "zero")
    assert main(["daily"]) == EXIT_ERROR
    assert sent == []  # a dry run never alerts
    assert main(["daily", "--write"]) == EXIT_ERROR
    assert sent == [(URL, "market-data: error", "error: ConfigError", "urgent")]
    assert "zero" not in capsys.readouterr().err


def test_deps_error_under_write_alerts(daily_world, monkeypatch):
    sent = _record_sends(monkeypatch)
    monkeypatch.setenv("NTFY_URL", URL)
    monkeypatch.setenv("MOF_DAILY_VERDICT_INDICES", "IDX1")
    monkeypatch.delenv("MOF_MARKET_REPORTS")
    assert main(["daily", "--write"]) == EXIT_ERROR
    assert sent == [(URL, "market-data: error", "error: ValueError", "urgent")]


def test_job_lock_unavailable_alerts(daily_world, monkeypatch):
    w = daily_world
    monkeypatch.setenv("NTFY_URL", URL)
    monkeypatch.setenv("MOF_DAILY_VERDICT_INDICES", "IDX1")
    blocker = w.paths["store"].parent / "reports-is-a-file"
    blocker.write_text("x")
    monkeypatch.setattr(
        run_module.DailyDeps,
        "from_env",
        classmethod(lambda cls, env=None: w.deps(reports=blocker)),
    )
    assert main(["daily", "--write"]) == EXIT_ERROR
    assert w.ntfy.sent == [
        {"title": "market-data: error", "priority": "urgent", "body": "error: FileExistsError"}
    ]


def test_job_lock_busy_does_not_alert(wired, monkeypatch):
    w = wired
    monkeypatch.setenv("NTFY_URL", URL)
    held = _hold(w.paths["reports"] / ".daily.lock")
    try:
        assert main(["daily", "--write"]) == EXIT_ERROR
    finally:
        held.close()
    assert w.ntfy.sent == []  # the active run alerts for itself


def test_deps_from_env_reads_the_store_from_env(tmp_path, monkeypatch):
    env = {
        "MOF_MARKET_REPORTS": str(tmp_path / "reports"),
        "MOF_MARKET_ARCHIVE": str(tmp_path / "archive"),
        "OPEN_DATA_STORE_DATA_ROOT": str(tmp_path / "store-from-env"),
        "OPEN_DATA_STORE_CATALOG": str(tmp_path / "from-env.ducklake"),
        "MOF_MARKET_STATE_DIR": "off",
    }
    monkeypatch.setenv("OPEN_DATA_STORE_DATA_ROOT", str(tmp_path / "process-store"))
    monkeypatch.setenv("OPEN_DATA_STORE_CATALOG", str(tmp_path / "process.ducklake"))
    deps = run_module.DailyDeps.from_env(env)
    assert deps.store_config.data_root == tmp_path / "store-from-env"
    assert deps.store_config.catalog == str(tmp_path / "from-env.ducklake")
    assert deps.backups == tmp_path / "store-from-env" / "backups"
    import os

    assert os.environ["OPEN_DATA_STORE_DATA_ROOT"] == str(tmp_path / "process-store")
    missing = {k: v for k, v in env.items() if k != "OPEN_DATA_STORE_CATALOG"}
    with pytest.raises(RuntimeError, match="OPEN_DATA_STORE_CATALOG"):
        run_module.DailyDeps.from_env(missing)
