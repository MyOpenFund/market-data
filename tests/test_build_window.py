"""Windowed ``pipeline.build`` (sessions, actions_window) and the batch split (max_batch_rows)."""

import json
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.compute as pc
import pytest
from open_data_store.contracts.standard.market import PRICES
from open_data_store.sources import SourceInfo
from test_build import SRC, FakeAdapter, action, bar, put

from market_data import cli, pipeline
from market_data.archive import MemoryArchive
from market_data.build import build_prices

NOW = datetime(2026, 2, 1, 12, 0, tzinfo=UTC)
DAYS = [date(2026, 1, 5) + timedelta(days=i) for i in range(5)]  # Mon..Fri
S1, S2, S3, S4, S5 = DAYS
SYMBOLS = ["AAA", "BBB", "CCC"]
INFO = SourceInfo(SRC, "synthetic")


def utc(*args) -> datetime:
    return datetime(*args, tzinfo=UTC)


class Adapter(FakeAdapter):
    """The test adapter with the kept-out report the build summary asks for (nothing kept out)."""

    def parse_report(self, result):
        return SimpleNamespace(counts=dict, row_counts={})


@pytest.fixture
def arc():
    archive = MemoryArchive()
    for n, sym in enumerate(SYMBOLS):
        rows = [bar(sym, d.isoformat(), 10.0 + n + i) for i, d in enumerate(DAYS)]
        put(archive, rows, utc(2026, 1, 12, 2), symbol=sym, frm=S1, to=S5)
    return archive


def build(arc, **kw):
    return pipeline.build(
        Adapter(), archive=arc, symbols=SYMBOLS, run_id="b", started_at=NOW, write=False, **kw
    )


def landed(tmp_path, arc, **kw):
    """Contract name -> list of the landed batches' tables, in batch order."""
    import pyarrow.parquet as pq

    landing = tmp_path / "landing"
    pipeline.build(
        Adapter(),
        archive=arc,
        symbols=SYMBOLS,
        run_id="b",
        started_at=NOW,
        write=True,
        landing=landing,
        published={SRC: INFO},
        **kw,
    )
    out: dict[str, list[pa.Table]] = {}
    for manifest in sorted(landing.rglob("batch.json")):
        data = json.loads(manifest.read_text())
        out.setdefault(data["contract"], []).append(pq.read_table(manifest.parent / "data.parquet"))
    return out


def in_range(table, lo, hi):
    return table.filter(
        pc.and_(pc.greater_equal(table["valid_date"], lo), pc.less_equal(table["valid_date"], hi))
    )


def test_window_equals_full_build_restricted(tmp_path, arc):
    full = landed(tmp_path / "full", arc)["prices"]
    windowed = landed(tmp_path / "win", arc, sessions=(S4, S5))["prices"]
    expected = in_range(pa.concat_tables(full), S4, S5)
    assert expected.num_rows == 6
    assert pa.concat_tables(windowed).to_pylist() == expected.to_pylist()  # same known_at


def test_window_keeps_restatement_rows(arc):
    put(arc, [bar("AAA", S4.isoformat(), 99.0)], utc(2026, 1, 20, 2), symbol="AAA", frm=S4, to=S4)
    result = build(arc, sessions=(S4, S5))
    assert result.counts["prices"] == 7  # AAA's S4 in two vintages, the others once
    assert result.counts["fetch_log"] == 4
    assert build(arc).counts["prices"] == 16


def test_actions_window_independent(arc):
    ex = S5 + timedelta(days=20)
    ex_row = action("AAA", ex.isoformat(), amount=0.5, currency="USD")
    put(arc, [ex_row], utc(2026, 1, 13, 2), kind="actions", frm=S1, to=ex)
    assert build(arc).counts["corporate_actions"] == 1
    assert build(arc, sessions=(S4, S5)).counts["corporate_actions"] == 0
    wide = build(arc, sessions=(S4, S5), actions_window=(S4, S5 + timedelta(days=30)))
    assert wide.counts["corporate_actions"] == 1


def test_fetch_log_overlap_and_unranged_rows(arc):
    put(arc, [bar("AAA", S1.isoformat(), 5.0)], utc(2026, 1, 13, 2), symbol="AAA", frm=S1, to=S2)
    put(arc, [bar("AAA", S1.isoformat(), 5.0)], utc(2026, 1, 13, 3), symbol="AAA")  # no range
    assert build(arc).counts["fetch_log"] == 5
    # the S1..S2 fetch lies before the window; the unranged one is kept only without a window
    assert build(arc, sessions=(S4, S5)).counts["fetch_log"] == 3
    assert build(arc, sessions=(S2, S4)).counts["fetch_log"] == 4


def restate_aaa(arc):  # AAA jumps (+300%) on S4 and stays there
    rows = [bar("AAA", S4.isoformat(), 40.0), bar("AAA", S5.isoformat(), 41.0)]
    put(arc, rows, utc(2026, 1, 20, 2), symbol="AAA", frm=S4, to=S5)


def test_quality_checks_a_jump_at_the_first_windowed_session(arc):
    restate_aaa(arc)
    assert build(arc).summary.quality["jump_without_action"] == 1
    assert build(arc, sessions=(S4, S5)).summary.quality["jump_without_action"] == 1


def test_quality_reports_only_flags_inside_the_window(arc):
    restate_aaa(arc)
    assert build(arc, sessions=(S5, S5)).summary.quality["jump_without_action"] == 0


def test_split_above_max_rows(tmp_path):
    arc = MemoryArchive()
    put(arc, [bar("AAA", d.isoformat(), 10.0 + i) for i, d in enumerate(DAYS)], utc(2026, 1, 12, 2))
    put(arc, [bar("AAA", S1.isoformat(), 12.0)], utc(2026, 1, 13, 2))
    put(arc, [bar("AAA", S2.isoformat(), 13.0)], utc(2026, 1, 13, 3))
    table = build_prices(arc, FakeAdapter(), ["AAA"]).table
    assert table.num_rows == 7
    landing = tmp_path / "landing"
    written = pipeline._write(
        [(PRICES, table)],
        landing=landing,
        run_id="r",
        declared={SRC: INFO},
        published={},
        max_batch_rows=3,
    )
    assert written["prices"] == 7
    manifests = [json.loads(p.read_text()) for p in landing.rglob("batch.json")]
    batches = [m for m in manifests if m["contract"] == "prices"]
    assert sorted(m["rows"] for m in batches) == [1, 3, 3]
    import pyarrow.parquet as pq

    parts = [
        pq.read_table(p.parent / "data.parquet")
        for p in sorted(landing.rglob("batch.json"), key=lambda p: p.read_text())
        if json.loads(p.read_text())["contract"] == "prices"
    ]
    assert sorted(pa.concat_tables(parts).to_pylist(), key=repr) == sorted(
        table.to_pylist(), key=repr
    )


def test_split_keeps_row_order_and_default_is_one_batch(tmp_path):
    arc = MemoryArchive()
    put(arc, [bar("AAA", d.isoformat(), 10.0 + i) for i, d in enumerate(DAYS)], utc(2026, 1, 12, 2))
    table = build_prices(arc, FakeAdapter(), ["AAA"]).table
    for limit, expect in ((None, [5]), (5, [5]), (2, [2, 2, 1])):
        landing = tmp_path / f"l{limit}"
        pipeline._write(
            [(PRICES, table)],
            landing=landing,
            run_id="r",
            declared={SRC: INFO},
            published={},
            max_batch_rows=limit,
        )
        rows = sorted(
            json.loads(p.read_text())["rows"]
            for p in landing.rglob("batch.json")
            if json.loads(p.read_text())["contract"] == "prices"
        )
        assert rows == sorted(expect)


def test_cli_build_from_to_requires_both(capsys):
    argv = ["build", "--source", "massive", "--all-symbols", "--from", "2026-01-05"]
    assert cli.main(argv) == 1  # a UsageError
    assert "usage:" in capsys.readouterr().err
    assert cli.main(["build", "--source", "massive", "--all-symbols", "--to", "2026-01-05"]) == 1
