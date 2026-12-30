"""The nightly check of the price repairs: ``check_repairs`` on a store repaired by the command
itself, then the run that reports it. Every price is made up."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime

import pyarrow as pa
import pytest
from open_data_store.contracts.standard.market import CORPORATE_ACTIONS, PRICES
from open_data_store.publisher import publish_pending
from open_data_store.writer.batch import write_batch
from repair_rows import ONE, action, actions, price, prices
from test_repair_command import place, published  # noqa: F401 - fixtures
from test_repair_draft import DAYS, span

from market_data import cli
from market_data.daily import run as run_module
from market_data.daily.notify import ntfy_message
from market_data.daily.repairs import (
    FAILED,
    OVERWRITTEN,
    UNREAD,
    RepairCheck,
    check_repairs,
    repair_line,
)
from market_data.repair.file import RepairLine, read_repair, write_repair

pytestmark = pytest.mark.usefixtures("no_network")


def _apply(place, path=None):  # noqa: F811
    """The file's repair applied and published; the name the check gives it."""
    assert place.run("apply", "--write", path=path) == 0
    place.publish()
    return place.sha(path)[:8]


def _source_sends(place, day, close, **changed):  # noqa: F811
    row = price(day, close, known_at=datetime.now(UTC), known_at_kind="collected",
                known_at_basis="fetch_time", volume=1001, **changed)  # fmt: skip
    place.land(PRICES, prices([row]))
    place.publish()


def _check(place):  # noqa: F811
    return check_repairs(place.cfg, place.reports)


def test_only_a_published_repair_is_checked(place):  # noqa: F811
    assert _check(place) == RepairCheck()  # none, and no reports directory
    assert place.draft([span()]) == 0
    assert _check(place) == RepairCheck()  # drafted
    assert place.run("apply", "--write") == 0
    assert _check(place) == RepairCheck()  # landed
    place.publish()
    assert _check(place) == RepairCheck(checked=1)
    assert _check(place).reasons() == set()


def test_an_overwritten_repair_is_named_every_night(place):  # noqa: F811
    was = place.closes()
    assert place.draft([span()]) == 0
    name = _apply(place)
    mended = place.closes()
    lines = read_repair(place.file, place.sha())
    day = lines[0].valid_date
    _source_sends(place, day, mended[day])  # the right close, another volume
    assert _check(place).overwritten == {}
    _source_sends(place, day, was[day])
    mine = [x for x in lines if x.valid_date == day]
    for _ in range(2):
        found = _check(place)
        assert found.overwritten == {name: len(mine)} and found.checked == 1
        assert found.reasons() == {OVERWRITTEN}


def test_a_value_a_later_repair_replaced_is_the_later_one_s(place):  # noqa: F811
    assert place.draft([span()]) == 0
    first = _apply(place)
    lines = read_repair(place.file, place.sha())
    one, two = (next(x for x in lines if x.valid_date == d) for d in sorted(
        {x.valid_date for x in lines})[:2])  # fmt: skip
    again = [replace(one, old_value=one.new_value, new_value=one.new_value + 0.01)]
    path = place.root / "second.csv"
    write_repair(path, again)
    second = _apply(place, path)
    assert _check(place) == RepairCheck(checked=2)
    _source_sends(place, one.valid_date, one.new_value)  # the first repair's value: overwritten
    assert _check(place).overwritten == {second: 1}
    _source_sends(place, two.valid_date, two.old_value)
    assert _check(place).overwritten == {first: 1, second: 1}
    # repaired anew: the last word is the third file's
    third = place.root / "third.csv"
    write_repair(third, [replace(x, reason="again") for x in (*again, two)])
    _apply(place, third)
    assert _check(place) == RepairCheck(checked=3)


def test_an_added_split_the_source_changes(place):  # noqa: F811
    row = dict(change="add", table="corporate_actions", source_code="my_broker",
               source_symbol="S1", instrument_id=ONE, valid_date=DAYS[60], action_type="split",
               action_seq=0, old_value=None, reason="missing")  # fmt: skip
    path = place.root / "split.csv"
    write_repair(path, [RepairLine(**row, field=f, new_value=v)
                        for f, v in (("ratio_old", 1.0), ("ratio_new", 2.0))])  # fmt: skip
    name = _apply(place, path)
    assert _check(place) == RepairCheck(checked=1)
    late = action(DAYS[60], "split", ratio_old=1.0, ratio_new=3.0, known_at=datetime.now(UTC))
    place.land(CORPORATE_ACTIONS, actions([late]))
    place.publish()
    assert _check(place).overwritten == {name: 1}


@pytest.mark.parametrize("damage", ["absent", "no reports", "garbled", "a directory"])
def test_a_repair_whose_file_cannot_be_read_is_not_ok(place, damage):  # noqa: F811
    assert place.draft([span()]) == 0
    name = _apply(place)
    (copy,) = place.private("repair.csv")
    copy.unlink()
    if damage == "garbled":
        copy.write_text("not a repair")
    elif damage == "a directory":
        copy.mkdir()
    reports = place.root / "elsewhere" if damage == "no reports" else place.reports
    found = check_repairs(place.cfg, reports)
    assert (found.checked, found.unread, found.reasons()) == (1, (name,), {UNREAD})


def test_a_shortened_copy_is_not_ok(place):  # noqa: F811
    """Still a well-formed file, but of fewer rows than the ledger says."""
    assert place.draft([span()]) == 0
    name = _apply(place)
    (copy,) = place.private("repair.csv")
    head, *lines = copy.read_text().splitlines(keepends=True)
    per_row = len({x.field for x in read_repair(place.file, place.sha())})
    copy.write_text("".join([head, *lines[:-per_row]]))
    found = _check(place)
    assert (found.checked, found.unread, found.reasons()) == (1, (name,), {UNREAD})


def test_the_step_line_always_says_how_many():
    assert RepairCheck().step() == "repairs: none checked=0 overwritten=0 unread=0"
    assert RepairCheck(2).step() == "repairs: ok checked=2 overwritten=0 unread=0"
    lost = RepairCheck(2, {"aaaaaaaa": 1})
    assert lost.step() == "repairs: degraded checked=2 overwritten=1 unread=0"
    assert RepairCheck(failed="OSError").step() == "repairs: degraded error=OSError"


def test_the_lines_of_the_notification():
    lost = RepairCheck(3, {"aaaaaaaa": 2, "bbbbbbbb": 1}, ("cccccccc",))
    assert repair_line(RepairCheck(3), ["missing"], 5) == []
    assert repair_line(lost, [OVERWRITTEN, UNREAD], 5) == [
        "2 price repair(s) overwritten: aaaaaaaa (2 value(s)), bbbbbbbb (1 value(s))",
        "1 price repair(s) not checked, file not readable: cccccccc",
        "other problems tonight: none",
    ]
    assert repair_line(lost, [OVERWRITTEN, UNREAD, "missing"], 1) == [
        "2 price repair(s) overwritten: aaaaaaaa (2 value(s)), and 1 more",
        "1 price repair(s) not checked, file not readable: cccccccc",
        "other problems tonight: yes, see the reasons",
    ]
    assert repair_line(lost, [], 0)[0] == "2 price repair(s) overwritten"
    assert repair_line(RepairCheck(failed="OSError"), [FAILED], 5) == [
        "price repairs not checked: OSError",
        "other problems tonight: none",
    ]
    _, body, _ = ntfy_message("degraded", None, None, 5, repair_line(lost, [], 5))
    assert body.startswith("degraded\n2 price repair(s) overwritten")


# --- in the run --------------------------------------------------------------------------------


def _wrong_close(world) -> tuple[dict, str]:
    """A close of the history file repaired: its row before, and the repair's name."""
    day = world.cal.history[5]
    (row,) = [
        r for r in world.read("prices").to_pylist()
        if r["source_code"] == "my_export" and r["valid_date"] == day
        and r["source_symbol"] == _symbol(world, "AAA")
    ]  # fmt: skip
    line = RepairLine(
        change="set", table="prices", source_code=row["source_code"],
        source_symbol=row["source_symbol"], instrument_id=world.instrument_of("AAA"),
        valid_date=day, action_type=None, action_seq=None, field="close",
        old_value=row["close"], new_value=row["close"] + 1.0, reason="made up",
    )  # fmt: skip
    path = world.paths["export"].parent / "fix.csv"
    sha256 = write_repair(path, [line])
    apply = ["repair", "apply", "--file", str(path), "--sha256", sha256, "--write"]
    assert cli.main(apply) == 0
    assert publish_pending(world.cfg).exit_code == 0
    return row, sha256[:8]


def _symbol(world, ticker) -> str:
    inst = world.instrument_of(ticker)
    (token,) = {
        r["id_value"] for r in world.read("instrument_identifiers").to_pylist()
        if r["instrument_id"] == inst and r["id_scheme"] == "source_symbol"
        and r["id_value"].startswith("my_export:")
    }  # fmt: skip
    return token.partition(":")[2]


def _overwrite(world, row) -> None:
    again = dict(
        {k: row[k] for k in PRICES.schema.names if k in row},
        volume=7, known_at=datetime.now(UTC), known_at_kind="collected",
        known_at_basis="fetch_time",
    )  # fmt: skip
    write_batch(PRICES, pa.Table.from_pylist([again], schema=PRICES.schema),
                landing_root=world.cfg.landing, run_id="again", producer="t")  # fmt: skip
    assert publish_pending(world.cfg).exit_code == 0


def test_the_night_names_an_overwritten_repair(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    assert "repairs: none checked=0" in w.run(write=False).line
    row, name = _wrong_close(w)
    dry = w.run(write=False)
    assert (dry.outcome, "repairs: ok checked=1 " in dry.line) == ("ok", True)
    assert (w.run().exit_code, w.reports()[-1]["repairs"]) == (
        0, {"checked": 1, "overwritten": {}, "unread": []}
    )  # fmt: skip
    assert w.ntfy.sent[-1]["body"] == "ok"
    assert "repairs: ok checked=1 overwritten=0 unread=0" in w.reports()[-1]["steps"]
    _overwrite(w, row)
    dry = w.run(write=False)
    assert (dry.outcome, OVERWRITTEN in dry.line) == ("degraded", True)

    result = w.run()
    report = w.reports()[-1]
    assert (result.outcome, result.exit_code) == ("degraded", 3)
    assert report["reasons"] == [OVERWRITTEN]
    assert report["repairs"] == {"checked": 1, "overwritten": {name: 1}, "unread": []}
    said = f"1 price repair(s) overwritten: {name} (1 value(s))\nother problems tonight: none"
    assert w.ntfy.sent[-1]["body"].endswith(said)
    assert w.ntfy.sent[-1]["priority"] == "high"
    summary = max(w.paths["reports"].glob("daily-*-report.md")).read_text()
    assert f"- Price repairs: 1 checked; overwritten: {name} (1 value(s))" in summary
    for text in (w.ntfy.sent[-1]["body"], json.dumps(report), summary, result.line):
        for private in (row["source_symbol"], str(row["close"]), str(row["close"] + 1.0)):
            assert private not in text


def test_a_new_gap_is_said_before_the_lasting_alarm(daily_world):
    w = daily_world
    w.catch_up(w.cal.due[-2])
    row, name = _wrong_close(w)
    _overwrite(w, row)
    w.massive.absent["BBB"], w.tiingo.unknown = w.cal.due[-1], {"BBB"}
    assert w.run().exit_code == 3
    body = w.ntfy.sent[-1]["body"].splitlines()
    assert {OVERWRITTEN} < set(w.reports()[-1]["reasons"])
    assert "BBB" in "\n".join(body[:-2]) and any(x.startswith("reasons: ") for x in body[:-2])
    assert body[-2:] == [
        f"1 price repair(s) overwritten: {name} (1 value(s))",
        "other problems tonight: yes, see the reasons",
    ]


def test_a_check_that_fails_degrades_and_keeps_the_night(daily_world, monkeypatch):
    w = daily_world
    w.catch_up(w.cal.due[-2])

    def broken(cfg, reports):
        raise OSError("/private/path")

    monkeypatch.setattr(run_module, "check_repairs", broken)
    result = w.run()
    report = w.reports()[-1]
    assert (result.exit_code, report["reasons"]) == (3, [FAILED])
    assert report["sessions_done"] == [w.cal.due[-1].isoformat()]
    assert "repairs: degraded error=OSError" in report["steps"]
    assert "price repairs not checked: OSError" in w.ntfy.sent[-1]["body"]
    assert report["repairs"]["failed"] == "OSError"
    summary = max(w.paths["reports"].glob("daily-*-report.md")).read_text()
    (line,) = [x for x in summary.splitlines() if x.startswith("- Price repairs: ")]
    assert line == "- Price repairs: not checked, the check failed: OSError"
    assert "/private/path" not in json.dumps(report) + summary + w.ntfy.sent[-1]["body"]
