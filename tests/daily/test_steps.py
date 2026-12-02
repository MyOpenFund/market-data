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


def capped(client, cap, *, first=(), needing=(), night=0) -> CappedFigi:
    return CappedFigi(client, cap, members_unmapped=set(first), needing=set(needing), night=night)


def names(figi: CappedFigi, asked: list[dict]) -> list[str]:
    return [asked[i]["idValue"] for i in figi.order(asked)]


def test_order_members_then_needing_then_rest():
    figi = capped(FakeFigi(), 10, first={"M2", "M1"}, needing={"K1"}, night=0)
    asked = jobs("R1", "K1", "R2", "M1", "R3", "M2")
    assert names(figi, asked) == ["M1", "M2", "K1", "R1", "R2", "R3"]


def test_spellings_compare_equal():
    assert spelling("brk.b") == spelling("BRK/B") == spelling("BRK-B") == "BRK-B"
    figi = capped(FakeFigi(), 10, first={"BRK.B"}, needing={"BF/B"})
    assert names(figi, jobs("X", "BF-B", "BRK-B")) == ["BRK-B", "BF-B", "X"]


def test_rotation_steps_by_the_group_s_slots():
    tickers = jobs(*(f"K{i}" for i in range(6)))
    seen = []
    for night in range(3):  # 6 jobs, 2 slots: three nights cover them all, no repeat
        figi = capped(FakeFigi(), 2, needing={f"K{i}" for i in range(6)}, night=night)
        seen += names(figi, tickers)[:2]
    assert sorted(seen) == [f"K{i}" for i in range(6)]


def test_rest_rotates_with_the_slots_left():
    tickers = jobs("M1", "R1", "R2", "R3", "R4")
    seen = []
    for night in range(2):  # 3 slots, 1 for the member, 2 for the rest: 2 nights cover it
        figi = capped(FakeFigi(), 3, first={"M1"}, night=night)
        order = names(figi, tickers)[:3]
        assert order[0] == "M1"
        seen += order[1:]
    assert sorted(seen) == ["R1", "R2", "R3", "R4"]


def test_cap_and_not_asked_answers_aligned():
    client = FakeFigi()
    figi = capped(client, 2, first={"M1"}, needing={"K1"})
    answers = figi.map(jobs("R1", "K1", "M1"))
    assert client.sent == [["M1", "K1"]]
    assert answers[0] == CappedFigi.NOT_ASKED
    assert answers[1]["data"][0]["compositeFIGI"] == "F-K1"
    assert answers[2]["data"][0]["compositeFIGI"] == "F-M1"
    assert figi.asked == 2


def test_asked_accounting_across_calls():
    client = FakeFigi()
    figi = capped(client, 3)
    figi.map(jobs("A", "B"))
    answers = figi.map(jobs("C", "D"))
    assert figi.asked == 3 and len(client.sent[-1]) == 1
    assert sum(a == CappedFigi.NOT_ASKED for a in answers) == 1
    assert figi.map(jobs("E")) == [CappedFigi.NOT_ASKED] and len(client.sent) == 2


def test_zero_cap_sends_nothing():
    client = FakeFigi()
    assert capped(client, 0).map(jobs("A")) == [CappedFigi.NOT_ASKED]
    assert client.sent == []
