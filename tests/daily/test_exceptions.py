from __future__ import annotations

from datetime import date
from pathlib import Path

import pyarrow as pa
import pytest

from market_data.daily.exceptions import (
    EXCEPTION_COLUMNS,
    EXCEPTION_REASONS,
    ExceptionsFileError,
    exception_covers,
    load_exceptions,
    to_recheck,
)

FIX = Path(__file__).parent.parent / "fixtures" / "daily"


def test_none_gives_empty_table():
    t = load_exceptions(None)
    assert t.num_rows == 0
    assert tuple(t.column_names) == EXCEPTION_COLUMNS


def test_header_only_is_valid_and_empty():
    t = load_exceptions(FIX / "exceptions_empty.csv")
    assert t.num_rows == 0
    assert tuple(t.column_names) == EXCEPTION_COLUMNS


def test_valid_file_loads_with_types():
    t = load_exceptions(FIX / "exceptions_valid.csv")
    assert t.num_rows == 2
    assert tuple(t.column_names) == EXCEPTION_COLUMNS
    assert t.schema.field("session_from").type == pa.date32()
    assert t.schema.field("recheck_by").type == pa.date32()
    assert t.schema.field("reason").type == pa.string()
    assert t.column("session_to").to_pylist()[1] == date(2026, 2, 2)
    assert "halted" in EXCEPTION_REASONS


def test_missing_column():
    with pytest.raises(ExceptionsFileError) as ei:
        load_exceptions(FIX / "exceptions_missing_column.csv")
    assert ei.value.problems == ["header: missing column recheck_by"]


def test_extra_column_named_by_header():
    with pytest.raises(ExceptionsFileError) as ei:
        load_exceptions(FIX / "exceptions_extra_column.csv")
    assert ei.value.problems == ["header: unexpected column at position 9"]
    assert "secret-note" not in str(ei.value)
    assert "note" not in " ".join(ei.value.problems)


def test_every_problem_listed_without_cell_text():
    with pytest.raises(ExceptionsFileError) as ei:
        load_exceptions(FIX / "exceptions_invalid.csv")
    p = ei.value.problems
    assert p == [
        "row 1: reason: not one of the allowed reasons",
        "row 2: session_to: before session_from",
        "row 3: session_from: not a YYYY-MM-DD date",
        "row 4: evidence: empty",
        "row 5: instrument_id: empty",
        "row 5: verified_by: empty",
    ]
    text = str(ei.value) + " ".join(p)
    for leak in ("bogus", "test-00", "2026-13", "example.com", "reviewer-a"):
        assert leak not in text


def test_session_to_may_equal_session_from():
    t = load_exceptions(FIX / "exceptions_valid.csv")
    assert exception_covers(t, "mof:test-002", date(2026, 2, 2))


def test_covers_inclusive_range_only():
    t = load_exceptions(FIX / "exceptions_valid.csv")
    assert exception_covers(t, "mof:test-001", date(2026, 1, 5))
    assert exception_covers(t, "mof:test-001", date(2026, 1, 9))
    assert not exception_covers(t, "mof:test-001", date(2026, 1, 4))
    assert not exception_covers(t, "mof:test-001", date(2026, 1, 10))
    assert not exception_covers(t, "mof:other", date(2026, 1, 6))


def test_past_recheck_still_covers_and_is_returned():
    t = load_exceptions(FIX / "exceptions_valid.csv")
    today = date(2026, 7, 1)
    assert exception_covers(t, "mof:test-001", date(2026, 1, 6))
    r = to_recheck(t, today)
    assert r.column("instrument_id").to_pylist() == ["mof:test-001"]
    assert to_recheck(t, date(2026, 6, 30)).num_rows == 0
    assert to_recheck(load_exceptions(None), today).num_rows == 0


VALID_HEADER = ",".join(EXCEPTION_COLUMNS)
VALID_ROW = "mof:test-001,2026-01-05,2026-01-09,halted,ev,reviewer-a,2026-01-12,2026-06-30"


def _write(tmp_path, content: bytes):
    p = tmp_path / "exc.csv"
    p.write_bytes(content)
    return p


def test_headerless_file_leaks_no_cell_text(tmp_path):
    p = _write(tmp_path, (VALID_ROW + "\n" + VALID_ROW + "\n").encode())
    with pytest.raises(ExceptionsFileError) as ei:
        load_exceptions(p)
    text = str(ei.value) + " ".join(ei.value.problems)
    for leak in ("mof:test-001", "2026-01-05", "halted", "reviewer-a"):
        assert leak not in text
    assert "header: unexpected column at position 1" in ei.value.problems


def test_invalid_utf8(tmp_path):
    p = _write(tmp_path, VALID_HEADER.encode() + b"\n\xff\xfe\n")
    with pytest.raises(ExceptionsFileError) as ei:
        load_exceptions(p)
    assert ei.value.problems == ["file: not valid UTF-8"]


def test_bom_is_ignored(tmp_path):
    p = _write(tmp_path, b"\xef\xbb\xbf" + (VALID_HEADER + "\n" + VALID_ROW + "\n").encode())
    assert load_exceptions(p).num_rows == 1


def test_duplicate_header_by_position(tmp_path):
    p = _write(tmp_path, (VALID_HEADER + ",reason\n").encode())
    with pytest.raises(ExceptionsFileError) as ei:
        load_exceptions(p)
    assert ei.value.problems == ["header: duplicate column at position 9"]


def test_wrong_cell_count(tmp_path):
    p = _write(tmp_path, (VALID_HEADER + "\n" + VALID_ROW + ",extra\n").encode())
    with pytest.raises(ExceptionsFileError) as ei:
        load_exceptions(p)
    assert ei.value.problems == ["row 1: wrong number of cells"]


def test_blank_lines_skipped_and_cells_stripped(tmp_path):
    row = " mof:test-001 , 2026-01-05 ,2026-01-09,halted, ev ,reviewer-a,2026-01-12,2026-06-30"
    p = _write(tmp_path, (VALID_HEADER + "\n\n" + row + "\n\n").encode())
    t = load_exceptions(p)
    assert t.num_rows == 1
    assert t.column("instrument_id").to_pylist() == ["mof:test-001"]
    assert t.column("evidence").to_pylist() == ["ev"]


def test_quoted_multiline_cell_loads_intact(tmp_path):
    cell = '"line one\nline two\u2028x"'
    row = f"mof:test-001,2026-01-05,2026-01-09,halted,{cell},reviewer-a,2026-01-12,2026-06-30"
    p = _write(tmp_path, (VALID_HEADER + "\n" + row + "\n").encode())
    t = load_exceptions(p)
    assert t.num_rows == 1
    assert t.column("evidence").to_pylist() == ["line one\nline two\u2028x"]
