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


# --- one-to-one claims ----------------------------------------------------------------------


def _counts_2020(res):
    return next(r for r in res.counts.to_pylist() if r["year"] == 2020)


def test_identical_rows_confirm_once_and_count_a_duplicate():
    row = {"change": "add", "ticker": "AAA", "effective_date": date(2020, 3, 23)}
    res = ic.confirm_changes(pub(row, row), BASE, SECS, today=TODAY)
    assert [r["member_id"] for r in res.confirmed.to_pylist()] == ["AAA UN"]
    c = _counts_2020(res)
    assert (c["public_rows"], c["confirmed"], c["public_duplicates"]) == (2, 1, 1)
    assert c["public_unconfirmed"] == 0


def test_friday_and_monday_rows_of_one_change_confirm_once():
    public = pub(
        {"ticker": "AAA", "effective_date": date(2020, 3, 20)},  # the review's Friday
        {"ticker": "AAA", "name": "Alpha Widgets", "effective_date": date(2020, 3, 23)},
    )
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    (row,) = res.confirmed.to_pylist()
    assert (row["member_id"], row["effective_date"]) == ("AAA UN", date(2020, 3, 23))
    assert _counts_2020(res)["public_duplicates"] == 1


def test_two_rows_with_distinct_dates_on_one_candidate_unconfirmed():
    public = pub(
        {"ticker": "AAA", "effective_date": date(2020, 3, 3)},
        {"ticker": "AAA", "effective_date": date(2020, 3, 23)},
    )
    res = ic.confirm_changes(public, BASE, SECS, today=TODAY)
    assert res.confirmed.num_rows == 0
    c = _counts_2020(res)
    assert (c["public_unconfirmed"], c["public_duplicates"]) == (2, 0)


def test_two_ticker_hits_unconfirmed():
    securities = secs([("AAA UN", "Alpha Widgets Inc", "AAA"), ("AAA UW", "Alpha Two Ltd", "")])
    snapshots = snaps([("SPX", P, "CCC UN"), ("SPX", D, "AAA UN"), ("SPX", D, "AAA UW")])
    public = pub({"ticker": "AAA", "effective_date": date(2020, 3, 23)})
    assert ic.confirm_changes(public, snapshots, securities, today=TODAY).confirmed.num_rows == 0


def test_ticker_hit_beats_a_better_name_match():
    securities = secs([("XXA UN", "Kappa Foods", "XXA"), ("YYB UN", "Lambda Foods Inc", "YYB")])
    snapshots = snaps([("SPX", P, "CCC UN"), ("SPX", D, "XXA UN"), ("SPX", D, "YYB UN")])
    public = pub({"ticker": "XXA", "name": "Lambda Foods Inc", "effective_date": date(2020, 3, 23)})
    res = ic.confirm_changes(public, snapshots, securities, today=TODAY)
    assert [r["member_id"] for r in res.confirmed.to_pylist()] == ["XXA UN"]


@pytest.mark.parametrize("ticker", ["qrs.b", "QRS/B", "QRS B", " qrs-b "])
def test_ticker_normalisation(ticker):
    securities = secs([("QRSB UN", "Rho Holdings", "QRS.B")])
    snapshots = snaps([("SPX", P, "CCC UN"), ("SPX", D, "QRSB UN")])
    public = pub({"ticker": ticker, "effective_date": date(2020, 3, 23)})
    res = ic.confirm_changes(public, snapshots, securities, today=TODAY)
    assert [r["member_id"] for r in res.confirmed.to_pylist()] == ["QRSB UN"]


# --- window edges -----------------------------------------------------------------------------

P0 = date(2020, 1, 31)
EDGES = snaps(
    [
        ("SPX", P0, "BBB UW"),
        ("SPX", P, "BBB UW"),
        ("SPX", P, "AAA UN"),  # enters in (P0, P]
        ("SPX", D, "BBB UW"),
        ("SPX", D, "AAA UN"),
        ("SPX", D, "CCC UN"),  # enters in (P, D]
    ]
)


def _confirmed(public, snapshots=EDGES):
    res = ic.confirm_changes(public, snapshots, SECS, today=TODAY)
    return [(r["member_id"], r["effective_date"]) for r in res.confirmed.to_pylist()]


def test_effective_date_on_a_snapshot_belongs_to_the_earlier_window():
    assert _confirmed(pub({"ticker": "AAA", "effective_date": P})) == [("AAA UN", P)]
    assert _confirmed(pub({"ticker": "CCC", "effective_date": P})) == []


def test_effective_date_on_the_later_snapshot_confirms():
    assert _confirmed(pub({"ticker": "CCC", "effective_date": D})) == [("CCC UN", D)]


def test_effective_date_on_a_non_session_snapshot_rolls_into_the_later_window():
    saturday = date(2020, 2, 29)
    snapshots = snaps(
        [("SPX", P0, "BBB UW"), ("SPX", saturday, "BBB UW"), ("SPX", D, "BBB UW"),
         ("SPX", D, "AAA UN")]
    )  # fmt: skip
    public = pub({"ticker": "AAA", "effective_date": saturday})
    assert _confirmed(public, snapshots) == [("AAA UN", date(2020, 3, 2))]


# --- parameters and cost ----------------------------------------------------------------------


@pytest.mark.parametrize("threshold", [0, 0.0, -0.1, 1.01, float("nan"), True, "0.9"])
def test_name_threshold_out_of_range_refused(threshold):
    public = pub({"ticker": "AAA", "effective_date": date(2020, 3, 23)})
    with pytest.raises(ValueError, match="name_threshold"):
        ic.confirm_changes(public, BASE, SECS, today=TODAY, name_threshold=threshold)


def test_name_threshold_one_is_allowed():
    public = pub({"ticker": "AAA", "effective_date": date(2020, 3, 23)})
    assert ic.confirm_changes(public, BASE, SECS, today=TODAY, name_threshold=1).confirmed.num_rows


def test_events_built_once_per_index_and_year(monkeypatch):
    calls = []
    real = ic.events

    def counting(code, start, end, **kw):
        calls.append((code, start.year))
        return real(code, start, end, **kw)

    monkeypatch.setattr(ic, "events", counting)
    days = [date(2020, 3, d) for d in (2, 3, 4, 5, 6, 20, 23)] + [date(2021, 3, 1)] * 2
    public = pub(*({"ticker": "NOPE", "effective_date": d} for d in days))
    ic.confirm_changes(public, BASE, SECS, today=TODAY)
    assert sorted(calls) == [("SPX", 2020), ("SPX", 2021)]
