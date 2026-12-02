"""The verdict over (index member, session) cells: classes, quality rules, guards, outcome."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
import pytest
from open_data_store.contracts.standard.market import INDEX_SNAPSHOTS, INSTRUMENT_IDENTIFIERS
from open_data_store.market.returns import RESOLVED_ACTIONS_SCHEMA, RESOLVED_PRICES_SCHEMA

from market_data.daily.exceptions import EXCEPTION_COLUMNS
from market_data.daily.verdict import (
    CELL_CLASSES,
    classify_cells,
    decide,
    guards,
    quality_issues,
)

LIVE = "fake_live"  # the daily source (its code is a parameter, never a literal in src/)
EXPORT = "fake_export"
D1, D2, D3, D4 = date(2026, 11, 23), date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 26)
A, B, C = "mof:test-aaa", "mof:test-bbb", "mof:test-ccc"

MEMBERS_SCHEMA = pa.schema(
    [("instrument_id", pa.string()), ("valid_from", pa.date32()), ("valid_to", pa.date32())]
)
TICKERS_SCHEMA = pa.schema(
    [
        ("instrument_id", pa.string()),
        ("ticker", pa.string()),
        ("valid_date", pa.date32()),
        ("valid_to", pa.date32()),
    ]
)
CELLS_SCHEMA = pa.schema(
    [
        ("instrument_id", pa.string()),
        ("session", pa.date32()),
        ("cls", pa.string()),
        ("ticker", pa.string()),
    ]
)


def members(*rows: tuple[str, date, date | None]) -> pa.Table:
    return pa.Table.from_pylist(
        [{"instrument_id": i, "valid_from": a, "valid_to": b} for i, a, b in rows],
        schema=MEMBERS_SCHEMA,
    )


def prices(*rows: tuple) -> pa.Table:
    """Resolved prices from ``(instrument_id, session, close[, source_code])``."""
    out = []
    for r in rows:
        iid, d, close = r[:3]
        src = r[3] if len(r) > 3 else LIVE
        out.append(
            {
                "instrument_id": iid,
                "session_date": d,
                "close": close,
                "volume": 1,
                "currency": "USD",
                "source_code": src,
            }
        )
    return pa.Table.from_pylist(out, schema=RESOLVED_PRICES_SCHEMA)


def mapped(*rows: tuple[str, date, date | None], source: str = LIVE) -> pa.Table:
    """``instrument_identifiers`` source_symbol rows of ``source`` from (id, from, to)."""
    known = datetime(2026, 11, 1, tzinfo=UTC)
    return pa.Table.from_pylist(
        [
            {
                "instrument_id": i,
                "id_scheme": "source_symbol",
                "id_value": f"{source}:X",
                "valid_to": b,
                "link_reason": None,
                "known_at_basis": "observed",
                "valid_date": a,
                "known_at": known,
                "known_at_kind": "fetched",
                "source_code": source,
                "source_doc_id": None,
            }
            for i, a, b in rows
        ],
        schema=INSTRUMENT_IDENTIFIERS.schema,
    )


def tickers(*rows: tuple[str, str, date, date | None]) -> pa.Table:
    return pa.Table.from_pylist(
        [{"instrument_id": i, "ticker": t, "valid_date": a, "valid_to": b} for i, t, a, b in rows],
        schema=TICKERS_SCHEMA,
    )


def figis(*rows: tuple[str, str]) -> pa.Table:
    return pa.Table.from_pylist(
        [{"instrument_id": i, "composite_figi": f} for i, f in rows],
        schema=pa.schema([("instrument_id", pa.string()), ("composite_figi", pa.string())]),
    )


def exceptions(*rows: tuple[str, date, date]) -> pa.Table:
    schema = pa.schema(
        [
            (c, pa.date32() if c in ("session_from", "session_to", "verified_at", "recheck_by")
             else pa.string())
            for c in EXCEPTION_COLUMNS
        ]
    )  # fmt: skip
    return pa.Table.from_pylist(
        [
            {
                "instrument_id": i,
                "session_from": a,
                "session_to": b,
                "reason": "halted",
                "evidence": "synthetic",
                "verified_by": "marc",
                "verified_at": date(2026, 11, 1),
                "recheck_by": date(2027, 1, 1),
            }
            for i, a, b in rows
        ],
        schema=schema,
    )


def actions(*rows: tuple) -> pa.Table:
    """Resolved actions from ``(instrument_id, ex_date, action_type[, ratio_old, ratio_new])``."""
    out = []
    for r in rows:
        iid, d, kind = r[:3]
        old, new = (r[3], r[4]) if len(r) > 3 else (None, None)
        out.append(
            {
                "instrument_id": iid,
                "ex_date": d,
                "action_type": kind,
                "action_seq": 0,
                "amount": 0.1 if old is None else None,
                "currency": "USD" if old is None else None,
                "amount_basis": None,
                "per_share_basis": None,
                "ratio_old": old,
                "ratio_new": new,
                "source_code": LIVE,
            }
        )
    return pa.Table.from_pylist(out, schema=RESOLVED_ACTIONS_SCHEMA)


def classify(**kw) -> pa.Table:
    args = {
        "members": members((A, D1, None)),
        "prices": prices(),
        "massive_mapped": mapped((A, D1, None)),
        "member_tickers": tickers((A, "AAA", D1, None)),
        "member_figis": figis(),
        "active_figis": set(),
        "delistings": {},
        "tiingo_absent": {},
        "exceptions": exceptions(),
        "sessions": [D1],
        "published_sessions": {D1, D2, D3},
        "massive_code": LIVE,
    }
    args.update(kw)
    return classify_cells(**args)


def classes(cells: pa.Table) -> dict[tuple[str, date], str]:
    return {
        (r["instrument_id"], r["session"]): r["cls"] for r in cells.to_pylist()
    }  # fmt: skip


# --- classes ------------------------------------------------------------------------------------


def test_cell_classes_vocabulary():
    assert CELL_CLASSES == (
        "ok",
        "explained_provider",
        "explained_exception",
        "unmapped",
        "missing",
        "session_not_published",
    )


def test_ok_cell():
    cells = classify(prices=prices((A, D1, 10.0)))
    assert cells.schema == CELLS_SCHEMA
    assert cells.to_pylist() == [{"instrument_id": A, "session": D1, "cls": "ok", "ticker": "AAA"}]


def test_session_not_published():
    assert classes(classify(published_sessions={D2})) == {(A, D1): "session_not_published"}


def test_explained_exception():
    cells = classify(exceptions=exceptions((A, D1, D1)))
    assert classes(cells) == {(A, D1): "explained_exception"}


def test_explained_provider_and_ticker_lookup_uses_tiingo_symbol():
    cells = classify(
        member_tickers=tickers((A, "BRK.B", D1, None)),
        delistings={"BRK.B": D1},
        tiingo_absent={"BRK-B": D1},
    )
    assert cells.to_pylist() == [
        {"instrument_id": A, "session": D1, "cls": "explained_provider", "ticker": "BRK.B"}
    ]


def test_unmapped():
    cells = classify(massive_mapped=mapped((A, D2, None)))  # mapping starts after the session
    assert classes(cells) == {(A, D1): "unmapped"}


def test_missing():
    assert classes(classify()) == {(A, D1): "missing"}


def test_mapping_of_another_source_does_not_count():
    assert classes(classify(massive_mapped=mapped((A, D1, None), source=EXPORT))) == {
        (A, D1): "unmapped"
    }


def test_price_wins_over_exception():
    cells = classify(prices=prices((A, D1, 10.0)), exceptions=exceptions((A, D1, D1)))
    assert classes(cells) == {(A, D1): "ok"}


def test_session_not_published_wins_over_exception():
    cells = classify(published_sessions=set(), exceptions=exceptions((A, D1, D1)))
    assert classes(cells) == {(A, D1): "session_not_published"}


def test_exception_wins_over_provider_and_unmapped():
    cells = classify(
        exceptions=exceptions((A, D1, D1)),
        massive_mapped=mapped(),
        delistings={"AAA": D1},
        tiingo_absent={"AAA": D1},
    )
    assert classes(cells) == {(A, D1): "explained_exception"}


def test_absent_from_ok_fetch_is_missing_not_delisted():
    # the session is published (a complete grouped answer) and the member simply is not in it:
    # no delisting, no Tiingo proof, no exception -> missing, never presumed delisted
    cells = classify(
        members=members((A, D1, None), (B, D1, None)),
        prices=prices((B, D1, 20.0)),
        massive_mapped=mapped((A, D1, None), (B, D1, None)),
        member_tickers=tickers((A, "AAA", D1, None), (B, "BBB", D1, None)),
    )
    assert classes(cells) == {(A, D1): "missing", (B, D1): "ok"}


def test_renamed_member_is_unmapped_not_provider():
    # the old ticker is in the inactive list, no Tiingo proof, the new ticker is not mapped yet
    cells = classify(
        member_tickers=tickers((A, "OLD", D1 - timedelta(days=30), D1), (A, "NEW", D1, None)),
        massive_mapped=mapped((A, D1 - timedelta(days=30), D1)),
        delistings={"OLD": D1 - timedelta(days=1)},
    )
    assert cells.to_pylist() == [
        {"instrument_id": A, "session": D1, "cls": "unmapped", "ticker": "NEW"}
    ]


def test_renamed_member_mapped_is_ok():
    cells = classify(
        member_tickers=tickers((A, "OLD", D1 - timedelta(days=30), D1), (A, "NEW", D1, None)),
        massive_mapped=mapped((A, D1 - timedelta(days=30), D1), (A, D1, None)),
        delistings={"OLD": D1 - timedelta(days=1)},
        prices=prices((A, D1, 12.0)),
    )
    assert classes(cells) == {(A, D1): "ok"}


def test_delisted_with_tiingo_proof_explained():
    cells = classify(
        sessions=[D1, D2, D3],
        members=members((A, D1, None)),
        delistings={"AAA": D2},
        tiingo_absent={"AAA": D2},
    )
    # D1: before the delisting; D3: after the proof's last session -> not explained
    assert classes(cells) == {
        (A, D1): "missing",
        (A, D2): "explained_provider",
        (A, D3): "missing",
    }


def test_stale_ticker_alive_figi_is_not_provider():
    # the ticker table is stale (OLD), OLD is in the inactive list and absent from the fallback,
    # but the instrument's FIGI is still in the active list: a rename, never a delisting
    stale = {
        "member_tickers": tickers((A, "OLD", D1 - timedelta(days=30), None)),
        "delistings": {"OLD": D1 - timedelta(days=1)},
        "tiingo_absent": {"OLD": D1},
        "member_figis": figis((A, "BBG000000AA1")),
    }
    alive = {"BBG000000AA1", "BBG000000ZZ9"}
    unmapped = classify(**stale, active_figis=alive, massive_mapped=mapped())
    assert classes(unmapped) == {(A, D1): "unmapped"}
    assert classes(classify(**stale, active_figis=alive)) == {(A, D1): "missing"}
    gone = classify(**stale, active_figis={"BBG000000ZZ9"})
    assert classes(gone) == {(A, D1): "explained_provider"}


def test_no_active_list_never_explains_a_member_with_figi():
    proofs = {"delistings": {"OLD": D1}, "tiingo_absent": {"OLD": D1}}
    cells = classify(
        **proofs,
        members=members((A, D1, None), (B, D1, None)),
        massive_mapped=mapped((A, D1, None), (B, D1, None)),
        member_tickers=tickers((A, "OLD", D1, None), (B, "OLD", D1, None)),
        member_figis=figis((A, "BBG000000AA1"), (B, None)),
        active_figis=None,
    )
    # A has a FIGI whose aliveness is unproved -> missing; B has none -> two-proof rule
    assert classes(cells) == {(A, D1): "missing", (B, D1): "explained_provider"}


def test_instrument_without_figi_keeps_two_proof_rule():
    cells = classify(
        delistings={"AAA": D1},
        tiingo_absent={"AAA": D1},
        member_figis=figis((B, "BBG000000AA1")),
        active_figis={"BBG000000AA1"},
    )
    assert classes(cells) == {(A, D1): "explained_provider"}


def test_unusable_close_is_not_ok():
    for bad in (float("nan"), 0.0, -1.0, float("inf")):
        assert classes(classify(prices=prices((A, D1, bad)))) == {(A, D1): "missing"}


def test_null_valid_from_raises():
    with pytest.raises(ValueError, match="valid_from"):
        classify(members=members((A, None, None)))


def test_delisted_without_tiingo_proof_missing():
    cells = classify(delistings={"AAA": D1})
    assert classes(cells) == {(A, D1): "missing"}


def test_member_without_ticker_has_null_ticker():
    cells = classify(member_tickers=tickers())
    assert cells.to_pylist() == [
        {"instrument_id": A, "session": D1, "cls": "missing", "ticker": None}
    ]


def test_cells_follow_membership_and_dedupe_across_indices():
    cells = classify(
        sessions=[D1, D2, D3],
        members=members((A, D1, D3), (A, D1, None), (B, D2, None), (C, D3 + timedelta(1), None)),
        prices=prices((A, D1, 1.0), (A, D2, 1.0), (A, D3, 1.0), (B, D2, 2.0), (B, D3, 2.0)),
        massive_mapped=mapped((A, D1, None), (B, D1, None)),
    )
    assert [(r["instrument_id"], r["session"]) for r in cells.to_pylist()] == [
        (A, D1),
        (A, D2),
        (A, D3),
        (B, D2),
        (B, D3),
    ]
    assert set(cells["cls"].to_pylist()) == {"ok"}


def test_no_members_no_cells():
    cells = classify(members=members())
    assert cells.schema == CELLS_SCHEMA
    assert cells.num_rows == 0


# --- quality ------------------------------------------------------------------------------------


def quality(p: pa.Table, a: pa.Table, m: set[str]) -> pa.Table:
    return quality_issues(
        p,
        a,
        m,
        jump_threshold=0.5,
        junction_max_gap=0.25,
        junction_sources=(EXPORT, LIVE),
    )


def test_jump_without_action_degrades_member_only():
    p = prices((A, D1, 10.0), (A, D2, 16.0), (B, D1, 10.0), (B, D2, 4.0), (C, D1, 10.0))
    issues = quality(p, actions(), {A, C})
    assert issues.to_pylist() == [
        {"instrument_id": A, "session": D2, "issue": "jump_without_action"}
    ]


def test_jump_at_threshold_is_not_an_issue():
    assert quality(prices((A, D1, 10.0), (A, D2, 15.0)), actions(), {A}).num_rows == 0


def test_jump_with_split_same_day_ok():
    p = prices((A, D1, 90.0), (A, D2, 30.0))
    assert quality(p, actions((A, D2, "split", 1.0, 3.0)), {A}).num_rows == 0
    assert quality(p, actions((A, D2, "cash_dividend_special")), {A}).num_rows == 0  # any type
    # an action on another day, or of another instrument, does not explain it
    issues = quality(p, actions((A, D1, "split", 1.0, 3.0), (B, D2, "split", 1.0, 3.0)), {A})
    assert issues["issue"].to_pylist() == ["jump_without_action"]


def test_junction_gap_adjusted_for_split():
    p = prices((A, D1, 100.0, EXPORT), (A, D2, 50.0, LIVE))
    assert quality(p, actions((A, D2, "split", 1.0, 2.0)), {A}).num_rows == 0


def test_junction_gap_without_split_flagged():
    p = prices((A, D1, 100.0, EXPORT), (A, D2, 70.0, LIVE), (B, D1, 100.0, EXPORT), (B, D2, 70.0))
    issues = quality(p, actions(), {A})
    assert issues.to_pylist() == [{"instrument_id": A, "session": D2, "issue": "junction_gap"}]


def test_junction_split_outside_window_not_applied():
    # a split on the export's last session is already in its close: not applied again
    p = prices((A, D1, 50.0, EXPORT), (A, D2, 50.0, LIVE))
    assert quality(p, actions((A, D1, "split", 1.0, 2.0)), {A}).num_rows == 0


def test_junction_across_other_source_between():
    p = prices((A, D1, 100.0, EXPORT), (A, D2, 100.0, "fake_other"), (A, D3, 140.0, LIVE))
    issues = quality(p, actions(), {A})
    assert issues.to_pylist() == [{"instrument_id": A, "session": D3, "issue": "junction_gap"}]
    # split-adjusted across the gap: a 2:1 split on D2 (in (last, first]) explains 100 -> 50
    p = prices((A, D1, 100.0, EXPORT), (A, D2, 50.0, "fake_other"), (A, D3, 50.0, LIVE))
    assert quality(p, actions((A, D2, "split", 1.0, 2.0)), {A}).num_rows == 0


def test_junction_checked_at_every_switch():
    p = prices((A, D1, 100.0, EXPORT), (A, D2, 200.0), (A, D3, 200.0, EXPORT), (A, D4, 200.0))
    issues = quality(p, actions(), {A})
    assert [(r["session"], r["issue"]) for r in issues.to_pylist()] == [
        (D2, "jump_without_action"),
        (D2, "junction_gap"),
    ]


def test_quality_ignores_unusable_closes():
    p = prices((A, D1, 10.0), (A, D2, float("nan")), (A, D3, 10.5), (B, D1, 0.0), (B, D2, 10.0))
    assert quality(p, actions(), {A, B}).num_rows == 0


def test_junction_within_gap_and_reverse_switch_ignored():
    p = prices((A, D1, 100.0, EXPORT), (A, D2, 110.0, LIVE), (A, D3, 109.0, EXPORT))
    assert quality(p, actions(), {A}).num_rows == 0


# --- guards -------------------------------------------------------------------------------------

TODAY = date(2026, 12, 2)


def snapshots(*rows: tuple[str, date]) -> pa.Table:
    known = datetime(2026, 11, 1, tzinfo=UTC)
    return pa.Table.from_pylist(
        [
            {
                "index_code": code,
                "source_symbol": "AAA",
                "snapshot_size": 1,
                "weight": None,
                "is_member": True,
                "known_at_basis": "observed",
                "valid_date": d,
                "known_at": known,
                "known_at_kind": "fetched",
                "source_code": EXPORT,
                "source_doc_id": None,
            }
            for code, d in rows
        ],
        schema=INDEX_SNAPSHOTS.schema,
    )


def test_composition_stale_guard_at_36_days():
    fresh = snapshots(("IDX1", TODAY - timedelta(days=60)), ("IDX1", TODAY - timedelta(days=35)))
    assert guards(fresh, ["IDX1"], TODAY, 35, {("IDX1", D1): 3}) == []
    stale = snapshots(("IDX1", TODAY - timedelta(days=36)), ("IDX2", TODAY))
    counts = {("IDX1", D1): 3, ("IDX2", D1): 3}
    assert guards(stale, ["IDX1", "IDX2"], TODAY, 35, counts) == ["composition_stale"]


def test_composition_absent_is_stale():
    counts = {("IDX1", D1): 3, ("IDX2", D1): 3}
    assert guards(snapshots(("IDX1", TODAY)), ["IDX1", "IDX2"], TODAY, 35, counts) == [
        "composition_stale"
    ]


def test_zero_members_guard():
    snaps = snapshots(("IDX1", TODAY))
    counts = {("IDX1", D1): 500, ("IDX1", D2): 0}
    assert guards(snaps, ["IDX1"], TODAY, 35, counts) == ["no_members"]
    # an index with no entry at all counts as zero members
    both = snapshots(("IDX1", TODAY), ("IDX2", TODAY))
    assert guards(both, ["IDX1", "IDX2"], TODAY, 35, {("IDX1", D1): 500}) == ["no_members"]
    assert guards(snapshots(), ["IDX1"], TODAY, 35, counts) == ["composition_stale", "no_members"]


# --- decide -------------------------------------------------------------------------------------


def cells_of(*cls: str) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {"instrument_id": f"mof:test-{k:04d}", "session": D1, "cls": c, "ticker": None}
            for k, c in enumerate(cls)
        ],
        schema=CELLS_SCHEMA,
    )


NO_ISSUES = quality(prices(), actions(), set())


def test_decide_binary():
    v = decide(cells_of(*(["ok"] * 1000), "missing"), NO_ISSUES, [], 0, False)
    assert v.outcome == "degraded"
    assert v.reasons == ("missing",)
    assert v.counts == {c: 0 for c in CELL_CLASSES} | {"ok": 1000, "missing": 1}
    assert v.gaps.to_pylist() == [
        {"instrument_id": "mof:test-1000", "session": D1, "cls": "missing", "ticker": None}
    ]
    ok = decide(cells_of(*(["ok"] * 1000)), NO_ISSUES, [], 0, False)
    assert (ok.outcome, ok.reasons, ok.gaps.num_rows) == ("ok", (), 0)


def test_decide_explained_cells_are_ok_and_to_recheck_not_degrading():
    v = decide(
        cells_of("ok", "explained_provider", "explained_exception", "session_not_published"),
        NO_ISSUES,
        [],
        2,
        False,
    )
    assert (v.outcome, v.reasons, v.to_recheck) == ("ok", (), 2)
    assert v.gaps["cls"].to_pylist() == [
        "explained_provider",
        "explained_exception",
        "session_not_published",
    ]


def test_decide_reasons_sorted_unique():
    issues = quality(
        prices((A, D1, 100.0, EXPORT), (A, D2, 10.0, LIVE), (B, D1, 1.0), (B, D2, 9.0)),
        actions(),
        {A, B},
    )
    member_cells = pa.Table.from_pylist(
        [{"instrument_id": i, "session": D2, "cls": "ok", "ticker": None} for i in (A, B)],
        schema=CELLS_SCHEMA,
    )  # the issues' (instrument, session) are member cells: they count
    v = decide(
        pa.concat_tables(
            [cells_of("unmapped", "missing", "missing", "session_not_published"), member_cells]
        ),
        issues,
        ["no_members", "composition_stale"],
        0,
        True,
    )
    assert v.outcome == "degraded"
    assert v.reasons == (
        "composition_stale",
        "jump_without_action",
        "junction_gap",
        "missing",
        "no_members",
        "session_not_published",
        "unmapped",
    )


def test_decide_null_class_degrades_and_is_a_gap():
    cells = cells_of("ok", "ok").set_column(2, "cls", pa.array(["ok", None], type=pa.string()))
    v = decide(cells, NO_ISSUES, [], 0, False)
    assert (v.outcome, v.reasons) == ("degraded", ("unclassified",))
    assert v.gaps.to_pylist() == [
        {"instrument_id": "mof:test-0001", "session": D1, "cls": None, "ticker": None}
    ]


def test_decide_unknown_class_raises():
    for weird in ("weird", "Missing"):
        with pytest.raises(ValueError, match="unknown class"):
            decide(cells_of("ok", weird), NO_ISSUES, [], 0, False)


def test_decide_zero_cells_degrades():
    v = decide(cells_of(), NO_ISSUES, [], 0, False)
    assert (v.outcome, v.reasons) == ("degraded", ("no_members",))
    assert v.counts == {c: 0 for c in CELL_CLASSES}


def test_decide_guard_alone_degrades():
    v = decide(cells_of("ok"), NO_ISSUES, ["composition_stale"], 0, False)
    assert (v.outcome, v.reasons) == ("degraded", ("composition_stale",))


def test_decide_issues_only_on_member_cells_with_their_ticker():
    issues = quality(
        prices((A, D1, 10.0), (A, D2, 20.0), (B, D1, 10.0), (B, D2, 20.0)), actions(), {A, B}
    )
    assert issues.num_rows == 2
    cells = pa.Table.from_pylist(
        [
            {"instrument_id": A, "session": D1, "cls": "ok", "ticker": "AAA"},
            {"instrument_id": A, "session": D2, "cls": "ok", "ticker": "AAA"},
            {"instrument_id": B, "session": D1, "cls": "ok", "ticker": "BBB"},
        ],  # B left the index before D2: its move on D2 is not a member's
        schema=CELLS_SCHEMA,
    )
    v = decide(cells, issues, [], 0, False)
    assert (v.outcome, v.reasons) == ("degraded", ("jump_without_action",))
    assert v.issues.to_pylist() == [
        {"instrument_id": A, "session": D2, "issue": "jump_without_action", "ticker": "AAA"}
    ]
    only_b = cells.filter(pa.compute.equal(cells["instrument_id"], B))
    assert decide(only_b, issues, [], 0, False).outcome == "ok"


def test_decide_counts_by_session():
    cells = pa.Table.from_pylist(
        [
            {"instrument_id": A, "session": D1, "cls": "ok", "ticker": None},
            {"instrument_id": B, "session": D1, "cls": "missing", "ticker": None},
            {"instrument_id": A, "session": D2, "cls": "ok", "ticker": None},
        ],
        schema=CELLS_SCHEMA,
    )
    v = decide(cells, NO_ISSUES, [], 0, False)
    zero = {c: 0 for c in CELL_CLASSES}
    assert v.counts_by_session == {
        D1.isoformat(): zero | {"ok": 1, "missing": 1},
        D2.isoformat(): zero | {"ok": 1},
    }


def test_decide_unresolved_members_degrade():
    v = decide(cells_of("ok"), NO_ISSUES, [], 0, False, unresolved=2)
    assert (v.outcome, v.reasons, v.unresolved) == ("degraded", ("members_unresolved",), 2)
    assert decide(cells_of("ok"), NO_ISSUES, [], 0, False).unresolved == 0
