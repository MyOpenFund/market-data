from datetime import UTC, date, datetime

import pyarrow as pa
import pytest
from open_data_store.contracts.standard.market import INDEX_CHANGES

from market_data import index_changes as ic
from market_data.tokens import token

TODAY = date(2026, 11, 29)
SALT = b"s" * 16


def snaps(rows):
    return pa.table(
        {
            "index": [r[0] for r in rows],
            "date": [r[1] for r in rows],
            "member_id": [r[2] for r in rows],
            "member_name": [None] * len(rows),
        }
    )


def secs(rows):
    return pa.table(
        {
            "member_id": [r[0] for r in rows],
            "name": [r[1] for r in rows],
            "last_ticker": [r[2] for r in rows],
        }
    )


def pub(*rows):
    cols = ic.PUBLIC_CHANGES_COLUMNS
    full = [
        dict(zip(cols, ("SPX", "add", None, None, None, "reason", "ref", "notice"), strict=True))
        | r
        for r in rows
    ]
    schema = pa.schema([(c, pa.date32() if c == "effective_date" else pa.string()) for c in cols])
    return pa.Table.from_pylist(full, schema=schema)


P, D = date(2020, 2, 28), date(2020, 3, 31)
SECS = secs(
    [
        ("AAA UN", "Alpha Widgets Inc", "AAA"),
        ("BBB UW", "Beta Gadgets Corp", "BBB"),
        ("CCC UN", "Gamma Tools Inc", "CCC"),
    ]
)
BASE = snaps(
    [("SPX", P, "BBB UW"), ("SPX", P, "CCC UN"), ("SPX", D, "AAA UN"), ("SPX", D, "CCC UN")]
)


def test_ticker_match_confirms_add_and_remove():
    public = pub(
        {"change": "add", "ticker": "aaa", "effective_date": date(2020, 3, 23)},
        {"change": "remove", "ticker": "BBB", "effective_date": date(2020, 3, 23)},
    )
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    got = {(r["change"], r["member_id"]) for r in res.confirmed.to_pylist()}
    assert got == {("add", "AAA UN"), ("remove", "BBB UW")}


def test_name_match_after_rename():
    public = pub(
        {"ticker": "ZZZ", "name": "Alpha Widgets, Inc.", "effective_date": date(2020, 3, 23)}
    )
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    assert [r["member_id"] for r in res.confirmed.to_pylist()] == ["AAA UN"]


def test_friday_dated_change_moves_to_effective_date():
    snapshots = snaps([("SPX", date(2020, 3, 20), "BBB UW"), ("SPX", D, "AAA UN")])
    public = pub({"ticker": "AAA", "effective_date": date(2020, 3, 20)})
    res = ic.confirm_changes(public, snapshots, SECS, today=TODAY)
    (row,) = res.confirmed.to_pylist()
    assert row["effective_date"] == date(2020, 3, 23)


def test_non_session_date_rolls_forward():
    public = pub({"ticker": "AAA", "effective_date": date(2020, 3, 22)})  # a Sunday
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    assert res.confirmed.to_pylist()[0]["effective_date"] == date(2020, 3, 23)


@pytest.mark.parametrize("day", [date(1976, 7, 1), date(2101, 1, 4)])
def test_date_before_session_calendar_is_unconfirmed_not_an_error(day):
    public = pub({"ticker": "AAA", "effective_date": day})
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    assert res.confirmed.num_rows == 0
    (row,) = [r for r in res.counts.to_pylist() if r["year"] == day.year]
    assert (row["public_rows"], row["public_unconfirmed"]) == (1, 1)


def test_change_outside_any_transition_unconfirmed():
    public = pub({"change": "add", "ticker": "CCC", "effective_date": date(2020, 3, 23)})
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    assert res.confirmed.num_rows == 0


def test_after_last_snapshot_unconfirmed():
    public = pub({"ticker": "AAA", "effective_date": date(2020, 6, 23)})
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    assert res.confirmed.num_rows == 0
    assert res.counts.to_pylist()[-1]["public_unconfirmed"] == 1


def test_ambiguous_name_unconfirmed():
    securities = secs(
        [("XXA UN", "Delta Mining Co", "XXA"), ("XXB UN", "Delta Mining Corp", "XXB")]
    )
    snapshots = snaps([("SPX", P, "CCC UN"), ("SPX", D, "XXA UN"), ("SPX", D, "XXB UN")])
    public = pub({"ticker": "QQQ", "name": "Delta Mining", "effective_date": date(2020, 3, 23)})
    res = ic.confirm_changes(public, snapshots, securities, today=TODAY)
    assert res.confirmed.num_rows == 0


def test_counts_add_up():
    public = pub(
        {"ticker": "AAA", "effective_date": date(2020, 3, 23)},
        {"ticker": "NOPE", "name": "Nothing Like It", "effective_date": date(2020, 3, 23)},
        {"ticker": "AAA", "effective_date": date(2021, 3, 23)},
    )
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    rows = res.counts.to_pylist()
    for r in rows:
        assert r["confirmed"] + r["public_unconfirmed"] == r["public_rows"]
    y2020 = next(r for r in rows if r["year"] == 2020)
    assert (y2020["snapshot_adds"], y2020["snapshot_removes"]) == (1, 1)
    assert (y2020["public_rows"], y2020["confirmed"]) == (2, 1)
    assert y2020["transitions_unconfirmed"] == 1  # the remove has no public row


def test_changes_table_tokens():
    public = pub({"ticker": "AAA", "effective_date": date(2020, 3, 23)})
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    table = ic.changes_table(
        res.confirmed,
        source_code="pub",
        snapshot_source_code="snap",
        salt=SALT,
        load_time=datetime(2026, 11, 29, tzinfo=UTC),
    )
    assert table.schema.equals(INDEX_CHANGES.schema)
    assert "member_id" not in table.column_names
    (row,) = table.to_pylist()
    assert row["source_symbol"] == token("snap", "AAA UN", SALT)
    assert row["is_active"] is True and row["known_at_basis"] == "load_time"
    assert row["valid_date"] == date(2020, 3, 23)
    # free text and URLs stay private: they may name the company
    assert row["reason"] is None and row["reference"] is None
    assert row["evidence_source"] == "notice"
    assert res.confirmed.to_pylist()[0]["reason"] == "reason"


def _write(tmp_path, lines):
    path = tmp_path / "public.csv"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


HEADER = ",".join(ic.PUBLIC_CHANGES_COLUMNS)


def test_read_public_changes_refuses_bad_rows(tmp_path):
    good = "SPX,add,AAA,Alpha Widgets Inc,2020-03-23,,ref,notice"
    assert ic.read_public_changes(_write(tmp_path, [HEADER, good])).num_rows == 1
    with pytest.raises(ValueError, match="columns"):
        ic.read_public_changes(_write(tmp_path, ["index_code,change", "SPX,add"]))
    with pytest.raises(ValueError, match="unknown change"):
        ic.read_public_changes(_write(tmp_path, [HEADER, good.replace(",add,", ",swap,")]))
    with pytest.raises(ValueError, match="undated"):
        ic.read_public_changes(_write(tmp_path, [HEADER, good.replace("2020-03-23", "")]))


LOAD1 = datetime(2026, 11, 1, tzinfo=UTC)
LOAD2 = datetime(2026, 11, 29, tzinfo=UTC)


def _published(confirmed, *, load_time=LOAD1, previous=None, snapshot="snap", indices=("SPX",)):
    return ic.changes_table(
        confirmed,
        source_code="pub",
        snapshot_source_code=snapshot,
        salt=SALT,
        load_time=load_time,
        previous=previous,
        indices=indices,
    )


def test_change_no_longer_confirmed_is_retired():
    both = pub(
        {"change": "add", "ticker": "AAA", "effective_date": date(2020, 3, 23)},
        {"change": "remove", "ticker": "BBB", "effective_date": date(2020, 3, 23)},
    )
    first = _published(ic.confirm_changes(both, BASE, SECS, today=TODAY).confirmed)
    only_add = pub({"change": "add", "ticker": "AAA", "effective_date": date(2020, 3, 23)})
    confirmed = ic.confirm_changes(only_add, BASE, SECS, today=TODAY).confirmed
    second = _published(confirmed, load_time=LOAD2, previous=first)
    rows = {(r["change"], r["is_active"]): r for r in second.to_pylist()}
    assert set(rows) == {("add", True), ("remove", False)}
    retired = rows[("remove", False)]
    assert retired["source_symbol"] == token("snap", "BBB UW", SALT)
    assert retired["known_at"] == LOAD2 and retired["valid_date"] == date(2020, 3, 23)


def test_changes_retirement_scope():
    public = pub({"change": "remove", "ticker": "BBB", "effective_date": date(2020, 3, 23)})
    confirmed = ic.confirm_changes(public, BASE, SECS, today=TODAY).confirmed
    nothing = confirmed.slice(0, 0)
    first = _published(confirmed)
    # another export's tokens, an index not in this run, another source: never retired
    assert _published(nothing, previous=first, snapshot="other").num_rows == 0
    assert _published(nothing, previous=first, indices=("NDX",)).num_rows == 0
    other_source = first.set_column(
        first.schema.get_field_index("source_code"), "source_code", pa.array(["x"], pa.string())
    )
    assert _published(nothing, previous=other_source).num_rows == 0
    # already retired: nothing more
    retired = _published(nothing, previous=first, load_time=LOAD2)
    assert retired["is_active"].to_pylist() == [False]
    again = _published(nothing, previous=pa.concat_tables([first, retired]), load_time=LOAD2)
    assert again.num_rows == 0
    with pytest.raises(ValueError, match="indices"):
        _published(nothing, previous=first, indices=None)
