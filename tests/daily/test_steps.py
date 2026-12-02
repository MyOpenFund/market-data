"""The daily run's private helpers: the OpenFIGI per-run cap and its asking order."""

from __future__ import annotations

from market_data.daily._steps import CappedFigi, spelling
from market_data.resolve.openfigi import us_ticker_job


class FakeFigi:
    def __init__(self) -> None:
        self.sent: list[list[str]] = []

    def map(self, jobs):
        self.sent.append([j["idValue"] for j in jobs])
        return [{"data": [{"compositeFIGI": f"F-{j['idValue']}"}]} for j in jobs]


def jobs(*tickers: str) -> list[dict]:
    return [us_ticker_job(t) for t in tickers]


def capped(client, cap, *, first=(), mapped=(), priced=(), night=0) -> CappedFigi:
    return CappedFigi(
        client,
        cap,
        members=set(first),
        mapped=set(mapped),
        priced=set(priced),
        night=night,
    )


def names(figi: CappedFigi, asked: list[dict]) -> list[str]:
    return [asked[i]["idValue"] for i in figi.order(asked)]


def test_member_share_then_one_pool():
    # cap 4: members get max(1, 4 // 2) = 2 slots, the pool the other 2
    figi = capped(FakeFigi(), 4, first={"M1", "M2", "M3"}, mapped={"K1"}, priced={"K1"})
    asked = jobs("R1", "K1", "M1", "M2", "M3")
    assert names(figi, asked) == ["M1", "M2", "R1", "K1"]


def test_mapped_series_whose_span_ended_is_never_asked():
    figi = capped(FakeFigi(), 10, mapped={"K1", "K2"}, priced={"K1"})
    assert names(figi, jobs("K1", "K2", "R1")) == ["K1", "R1"]


def test_unused_pool_slots_go_back_to_members():
    figi = capped(FakeFigi(), 4, first={"M1", "M2", "M3"})
    assert names(figi, jobs("M1", "M2", "M3", "R1")) == ["M1", "M2", "R1", "M3"]


def test_spellings_compare_equal():
    assert spelling("brk.b") == spelling("BRK/B") == spelling("BRK-B") == "BRK-B"
    figi = capped(FakeFigi(), 10, first={"BRK.B"}, mapped={"BF/B"}, priced={"bf.b"})
    assert names(figi, jobs("BF-B", "BRK-B")) == ["BRK-B", "BF-B"]


def test_pool_rotation_covers_in_ceil_n_over_s_nights():
    pool = [f"P{i}" for i in range(7)]
    seen = []
    for night in range(4):  # 7 jobs, 2 slots: ceil(7 / 2) = 4 nights
        seen += names(capped(FakeFigi(), 2, night=night), jobs(*pool))
    assert set(seen) == set(pool)


def test_member_share_rotates():
    # cap 3: one member slot a night; three members are each asked within three nights
    tickers = jobs("M1", "M2", "M3", "R1", "R2")
    firsts = {
        names(capped(FakeFigi(), 3, first={"M1", "M2", "M3"}, night=n), tickers)[0]
        for n in range(3)
    }
    assert firsts == {"M1", "M2", "M3"}


def test_cap_and_not_asked_answers_aligned():
    client = FakeFigi()
    figi = capped(client, 2, first={"M1"}, mapped={"K1"}, priced={"K1"})
    answers = figi.map(jobs("R1", "K1", "M1"))
    assert client.sent == [["M1", "R1"]]
    assert answers[1] == CappedFigi.NOT_ASKED
    assert answers[0]["data"][0]["compositeFIGI"] == "F-R1"
    assert answers[2]["data"][0]["compositeFIGI"] == "F-M1"
    assert figi.asked == 2


def test_asked_accounting_across_calls():
    client = FakeFigi()
    figi = capped(client, 3)
    figi.map(jobs("A", "B"))
    answers = figi.map(jobs("C", "D"))
    assert client.sent == [["A", "B"], ["C"]] and figi.asked == 3
    assert answers[1] == CappedFigi.NOT_ASKED
    assert figi.map(jobs("E")) == [CappedFigi.NOT_ASKED] and client.sent == [["A", "B"], ["C"]]


def test_zero_cap_sends_nothing():
    client = FakeFigi()
    assert capped(client, 0).map(jobs("A")) == [CappedFigi.NOT_ASKED]
    assert client.sent == []


def test_mapped_member_is_in_the_member_share():
    # a member ticker takes the member share even when mapped and priced (I8)
    figi = capped(FakeFigi(), 2, first={"M1"}, mapped={"M1", "K1"}, priced={"M1", "K1"})
    assert names(figi, jobs("K1", "R1", "M1")) == ["M1", "K1"]


def test_provider_failure_answers_not_asked_and_is_recorded():
    import httpx

    from market_data.resolve.openfigi import OpenFigiError

    for exc in (OpenFigiError("HTTP 429 after 3 retries"), httpx.ConnectError("synthetic")):

        class Broken(FakeFigi):
            def map(self, jobs, _exc=exc):
                raise _exc

        figi = capped(Broken(), 3)
        assert figi.map(jobs("A", "B")) == [CappedFigi.NOT_ASKED] * 2
        assert figi.failed == type(exc).__name__ and figi.asked == 0
        # the client is not asked again once it failed this run
        assert figi.map(jobs("C")) == [CappedFigi.NOT_ASKED]


def test_member_counts_start_at_the_first_snapshot():
    from datetime import date

    import pyarrow as pa

    from market_data.daily._steps import member_counts

    table = pa.table(
        {
            "instrument_id": ["a", "b"],
            "index_code": ["NEW", "NEW"],
            "valid_from": [date(2026, 1, 7), date(2026, 1, 7)],
            "valid_to": pa.array([None, None], pa.date32()),
        }
    )
    days = [date(2026, 1, 5), date(2026, 1, 6), date(2026, 1, 7), date(2026, 1, 8)]
    counts = member_counts(table, days, starts={"NEW": date(2026, 1, 7)})
    assert counts == {("NEW", date(2026, 1, 7)): 2, ("NEW", date(2026, 1, 8)): 2}
    # a session on or after the first snapshot with no member still counts zero
    counts = member_counts(table, days, starts={"NEW": date(2026, 1, 6)})
    assert counts[("NEW", date(2026, 1, 6))] == 0


def test_unresolved_cells_count_covered_sessions():
    from datetime import date

    import pyarrow as pa

    from market_data.daily._steps import unresolved_cells

    table = pa.table(
        {
            "source_code": ["x", "x"],
            "source_symbol": ["s1", "s2"],
            "first_seen": [date(2026, 1, 1), date(2026, 1, 6)],
            "last_seen": [date(2026, 1, 1), date(2026, 1, 6)],
            "valid_to": pa.array([date(2026, 1, 6), None], pa.date32()),
        }
    )
    days = [date(2026, 1, 5), date(2026, 1, 6), date(2026, 1, 7)]
    assert unresolved_cells(table, days) == 1 + 2  # s1 on 01-05; s2 on 01-06 and 01-07
