"""The daily run's private helpers: the OpenFIGI per-run cap and its asking order."""

from __future__ import annotations

from market_data.daily._steps import CappedFigi
from market_data.resolve.openfigi import us_ticker_job


class FakeFigi:
    def __init__(self) -> None:
        self.sent: list[list[str]] = []

    def map(self, jobs):
        self.sent.append([j["idValue"] for j in jobs])
        return [{"data": [{"compositeFIGI": f"F-{j['idValue']}"}]} for j in jobs]


def jobs(*tickers: str) -> list[dict]:
    return [us_ticker_job(t) for t in tickers]


def capped(client, cap, *, first=(), mapped=(), offset=0) -> CappedFigi:
    return CappedFigi(client, cap, members_unmapped=set(first), mapped=set(mapped), offset=offset)


def test_order_members_then_mapped_then_rotated_rest():
    figi = capped(FakeFigi(), 10, first={"M2", "M1"}, mapped={"K1"}, offset=1)
    asked = jobs("R1", "K1", "R2", "M1", "R3", "M2")
    assert [asked[i]["idValue"] for i in figi.order(asked)] == [
        "M1", "M2", "K1", "R2", "R3", "R1"
    ]  # fmt: skip


def test_rotation_follows_the_night():
    tickers = jobs("R1", "R2", "R3")
    heads = {capped(FakeFigi(), 1, offset=n).order(tickers)[0] for n in range(3)}
    assert heads == {0, 1, 2}  # over three nights every ticker is asked first once


def test_cap_and_not_asked_answers_aligned():
    client = FakeFigi()
    figi = capped(client, 2, first={"M1"}, mapped={"K1"})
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
    assert figi.asked == 3 and client.sent == [["A", "B"], ["C"]]
    assert answers[1] == CappedFigi.NOT_ASKED
    assert figi.map(jobs("E")) == [CappedFigi.NOT_ASKED] and client.sent[-1] == ["C"]


def test_zero_cap_sends_nothing():
    client = FakeFigi()
    assert capped(client, 0).map(jobs("A")) == [CappedFigi.NOT_ASKED]
    assert client.sent == []
