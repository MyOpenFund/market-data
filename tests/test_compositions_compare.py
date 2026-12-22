"""``market-data compositions --compare``: every composition of a file source against Wikipedia's of
the same date (chantier 7, task 8).

``my_broker`` is the file source of the operator: its members are tokens, its instruments carry
the ticker they had last. Lower-case names are instruments, upper-case ones tickers."""

import json
from datetime import date, timedelta

import pyarrow as pa
import pytest
from open_data_store.contracts.standard.market import INDEX_SNAPSHOTS, INSTRUMENT_IDENTIFIERS
from open_data_store.sources import SourceInfo
from test_compositions_history import SHIPPED, company, in_force
from test_compositions_links import mapped, rename
from test_compositions_step import REPLAY, Nights, at, real_page
from test_compositions_timeline import NDX, SINCE_2015, SMALL, SMALL_NDX, SPX, real

from market_data import pipeline
from market_data.compositions.pages import Change
from market_data.compositions.timeline import Correction, first_build

FILE = "my_broker"
DECLARED = SourceInfo(code=FILE, licence="synthetic broker terms", origin="file")
START = date(2015, 1, 1)


def day(text: str) -> date:
    return date.fromisoformat(text)


def filed(index_code: str, compositions: dict[date, list[str]], gone: tuple = ()) -> pa.Table:
    """The snapshots of the file source: one token a member. ``gone``: rows that say it is not."""
    rows = [
        {
            "source_code": FILE,
            "index_code": index_code,
            "source_symbol": token,
            "is_member": token not in gone,
            "weight": None,
            "snapshot_size": len(tokens),
            "valid_date": on,
            "known_at": at(1),
            "known_at_kind": "collected",
            "known_at_basis": "load_time",
            "source_doc_id": None,
        }
        for on, tokens in compositions.items()
        for token in tokens
    ]
    return pa.Table.from_pylist(rows, schema=INDEX_SNAPSHOTS.schema)


def known_as(*lines: str) -> pa.Table:
    """ "t-left left LEFT": the token is that instrument, whose last ticker is LEFT."""
    parts = [line.split() for line in lines]
    links = [f"{FILE}:{token} {instrument} 2000-01-03" for token, instrument, *_ in parts]
    tokens = mapped(*links, source=FILE, at=at(1))
    named = [
        row | {"id_scheme": "ticker", "id_value": ticker}
        for row, (_, _, *tickers) in zip(tokens.to_pylist(), parts, strict=True)
        for ticker in tickers
    ]
    named = list({(row["instrument_id"], row["id_value"]): row for row in named}.values())
    return pa.concat_tables([tokens, pa.Table.from_pylist(named, schema=tokens.schema)])


class Compare(Nights):
    """A store that Wikipedia's rows enter in August 2026 only, as the owner's."""

    def __init__(self, tmp_path, store=None, **options) -> None:
        super().__init__(tmp_path, store, **options)
        self.declared = {FILE: DECLARED}

    def file(self, code: str, compositions: dict[str, str], *known: str) -> None:
        table = filed(code, {day(on): tokens.split() for on, tokens in compositions.items()})
        self.store.rows[INDEX_SNAPSHOTS] = pa.concat_tables(
            [self.store.read(INDEX_SNAPSHOTS), table]
        )
        if known:
            self.store.add(INSTRUMENT_IDENTIFIERS, known_as(*known), at(1))

    def compare(self, now=None, since=START, write=True, **options) -> pipeline.StepResult:
        before = {name: table.num_rows for name, table in self.store.rows.items()}
        self.clock.at = now or at(10)
        given = {"corrections": self.options["corrections"], "rules": self.rules} | options
        self.result = pipeline.compare_compositions(
            given.pop("rules"),
            archive=self.archive,
            snapshots=self.store.read(INDEX_SNAPSHOTS),
            changes=self.store.read(pipeline.INDEX_CHANGES),
            identifiers=self.store.read(INSTRUMENT_IDENTIFIERS),
            published=self.declared | self.store.sources,
            daily_code="massive",
            since=since,
            now=self.clock,
            run_id="compare",
            write=write,
            reports=self.root / "reports" if write else None,
            **given,
        )
        assert not self.landing.exists() and before == {
            name: table.num_rows for name, table in self.store.rows.items()
        }
        return self.result

    def names(self, code: str = "SPX") -> dict:
        path = self.result.run_dir / pipeline.COMPARISON_FILE
        return json.loads(path.read_text())["indices"][code]


def counts(compared: int, median: int = 0, most: int = 0, **others: int) -> dict[str, int]:
    names = "only_file", "only_wikipedia", "unnamed", "by_ticker", "not_compared"
    given = dict.fromkeys(names, 0) | others
    return {"compared": compared, "median": median, "most": most} | given


@pytest.fixture
def small(tmp_path) -> Compare:
    """Today A and B; LEFT was replaced by B in March 2025, before the first price of the store.
    Wikipedia's rows are published since 3 August 2026."""
    store = Compare(tmp_path)
    turn = day("2025-03-03")
    store.page("A B", Change(turn, "add", "B"), Change(turn, "remove", "LEFT"))
    store.daily("A a 2026-01-02", "B b 2026-01-02", "C c 2026-01-02")
    store.run(4)
    assert min(store.held()) == day("2026-08-03")
    store.file(
        "SPX",
        {
            "2025-01-31": "t-a t-left",
            "2025-03-31": "t-a t-b",
            "2025-06-30": "t-a t-c",  # C instead of B: the invented difference
            "2026-07-31": "t-a t-b",
            "2026-08-05": "t-a t-b",
        },
        "t-a a A",
        "t-b b B",
        "t-c c C",
        "t-left left LEFT",
    )
    return store


# --- the comparison -------------------------------------------------------------------------------


def test_one_difference_is_found_on_its_date_only(small):
    requests = len(small.wiki.requests)
    result = small.compare()
    assert (result.outcome, result.counts) == (
        "ok",
        {"compared": 5, "not_compared": 0, "identical": 4, "median": 0, "most": 2},
    )
    assert result.by_year == {
        "SPX": {
            "2025": counts(3, most=2, only_file=1, only_wikipedia=1, by_ticker=1),
            "2026": counts(2),
        }
    }
    names = small.names()
    assert names["differences"] == [
        {
            "date": "2025-06-30",
            "source": FILE,
            "only_file": [["c", "C"]],
            "file_without_instrument": [],
            "only_wikipedia": ["B"],
        }
    ]
    assert names["paired_by_ticker"] == [["LEFT", "left", "2025-01-31", "2025-01-31"]]
    # nothing asked, and no name outside the private file
    assert len(small.wiki.requests) == requests
    record = pipeline.save_piece(small.root / "reports", result).read_text()
    assert json.loads(record)["by_year"] == result.by_year
    for text in (result.line(), record):
        assert "LEFT" not in text and "t-c" not in text and '"C"' not in text
    # a dry run says the same and writes nothing
    again = small.compare(write=False)
    assert (again.counts, again.by_year, again.run_dir) == (result.counts, result.by_year, None)


def test_the_published_compositions_are_the_ones_compared(small):
    """From the first published date, what the store holds, right or not."""
    table = small.store.read(INDEX_SNAPSHOTS)
    rows = [
        row | {"is_member": False, "known_at": at(5)}
        for row in table.to_pylist()
        if (row["source_code"], row["source_symbol"]) == ("wikipedia", "B")
    ]
    wrong = pa.Table.from_pylist(rows, schema=table.schema)
    small.store.rows[INDEX_SNAPSHOTS] = pa.concat_tables([table, wrong])
    small.compare()
    assert [d["date"] for d in small.names()["differences"]] == ["2025-06-30", "2026-08-05"]


def test_two_instruments_are_never_paired_by_their_ticker(small):
    """The daily source gives B to another company than the file does: a wrong link shows."""
    moved = mapped("B b 2026-01-02 2026-01-02", "B other-b 2026-01-02", at=at(5))
    small.store.add(INSTRUMENT_IDENTIFIERS, moved, at(5))
    small.compare()
    assert [(d["date"], d["only_file"], d["only_wikipedia"]) for d in small.names()["differences"]][
        0
    ] == ("2025-03-31", [["b", "B"]], ["B"])


def test_the_ticker_a_member_took_later(small):
    """OLD became LATE, then left: the file knows it under its last ticker. A member of the file
    without instrument has no ticker either: it differs."""
    small.page(
        "A B", Change(day("2025-09-01"), "remove", "LATE"), Change(day("2025-09-01"), "add", "B")
    )
    small.wiki.client(small.archive, small.clock).fetch(SPX.changes_title)
    small.store.rows[INDEX_SNAPSHOTS] = small.store.read(INDEX_SNAPSHOTS).slice(0, 0)
    small.file(
        "SPX", {"2025-01-31": "t-a t-old", "2025-07-31": "t-a t-new", "2025-08-29": "t-a t-x"}
    )
    small.store.add(INSTRUMENT_IDENTIFIERS, known_as("t-old late LATE", "t-new late LATE"), at(1))
    renamed = (rename("2025-06-02", "OLD", "LATE"),)
    result = small.compare(corrections=renamed)
    assert result.by_year["SPX"]["2025"] == counts(
        3, most=1, only_wikipedia=1, unnamed=1, by_ticker=1
    )
    names = small.names()
    assert [
        (d["date"], d["only_file"], d["file_without_instrument"], d["only_wikipedia"])
        for d in names["differences"]
    ] == [("2025-08-29", [], ["t-x"], ["LATE"])]
    assert names["paired_by_ticker"] == [
        ["LATE", "late", "2025-07-31", "2025-07-31"],
        ["OLD", "late", "2025-01-31", "2025-01-31"],
    ]


def test_a_member_of_the_file_without_instrument_counts_once(small):
    """It is one of the members that only Wikipedia seems to have, nobody knows which: one
    difference on the date, not two. A second one there is a second difference."""
    small.file(
        "SPX", {"2025-04-30": "t-a t-x", "2025-05-30": "t-x t-y", "2025-07-31": "t-a t-b t-x"}
    )
    result = small.compare()
    named = {d["date"]: d for d in small.names()["differences"]}
    said = {
        day: (len(d["only_file"]), d["file_without_instrument"], d["only_wikipedia"])
        for day, d in named.items()
    }
    assert said == {
        "2025-04-30": (0, ["t-x"], ["B"]),
        "2025-05-30": (0, ["t-x", "t-y"], ["A", "B"]),
        "2025-06-30": (1, [], ["B"]),
        "2025-07-31": (0, ["t-x"], []),
    }
    # 0, 1, 2, 2, 1 and 0 differing members: the first two dates of the year agree
    assert result.by_year["SPX"]["2025"] == counts(
        6, median=1, most=2, only_file=1, only_wikipedia=4, unnamed=2, by_ticker=1
    )


def test_a_company_that_took_the_ticker_of_the_one_it_bought(tmp_path):
    """ACE bought Chubb, and took its name and its ticker. The file knows both by the ticker CB:
    ``--compare`` pairs one of them, not ACE (README: two false differences until January 2016)."""
    store = Compare(tmp_path)
    store.page("CB", Change(day("2025-06-02"), "remove", "ACE"))
    store.options["corrections"] = tuple(
        Correction("SPX", day("2025-06-02"), action, "CB", None, "https://example.com/notice")
        for action in ("remove", "add")
    )
    store.daily("CB chubb-limited 2026-01-02")
    store.run(4)
    store.file(
        "SPX",
        {"2025-01-31": "t-ace t-chubb", "2025-07-31": "t-ace"},
        "t-ace chubb-limited CB",
        "t-chubb a-chubb-corp CB",
    )
    assert store.compare().by_year["SPX"] == {
        "2025": counts(2, 2, 2, only_file=1, only_wikipedia=1, by_ticker=1)
    }
    (found,) = store.names()["differences"]
    assert (found["date"], found["only_wikipedia"]) == ("2025-01-31", ["ACE"])


def test_what_cannot_be_compared_is_said(small):
    """A correction that fits nothing: the walk back is a conflict. The published dates are
    compared, the others counted, and the run is degraded."""
    result = small.compare(corrections=(rename("2025-05-01", "NOBODY", "NONE"),))
    assert (result.outcome, result.reasons) == ("degraded", ("composition_conflict",))
    assert result.by_year["SPX"] == {
        "2025": counts(0, not_compared=3),
        "2026": counts(1, not_compared=1),
    }
    assert small.names()["not_compared"] == ["2025-01-31", "2025-03-31", "2025-06-30", "2026-07-31"]


def test_nothing_to_compare_is_no_success(small, tmp_path):
    result = small.compare(since=day("2026-08-06"))
    assert (result.outcome, result.reasons) == ("degraded", ("nothing_compared",))
    assert result.counts["compared"] == 0 and result.by_year == {"SPX": {}}
    # a source that is no file is not compared
    small.declared = {}
    assert small.compare().reasons == ("nothing_compared",)
    empty = Compare(tmp_path / "empty")
    assert empty.compare().reasons == ("wikipedia_unavailable", "nothing_compared")


def test_each_index_with_its_own_file_compositions(tmp_path):
    store = Compare(tmp_path, rules=(SMALL, SMALL_NDX))
    store.page("A B")
    store.page("A N", rule=SMALL_NDX)
    store.daily("A a 2026-01-02", "B b 2026-01-02", "N n 2026-01-02")
    store.run(4)
    store.file("SPX", {"2026-07-31": "t-a t-b"}, "t-a a A", "t-b b B", "t-n n N")
    store.file("NDX", {"2026-07-31": "t-a t-b"})
    assert store.compare().by_year == {
        "SPX": {"2026": counts(1)},
        "NDX": {"2026": counts(1, 2, 2, only_file=1, only_wikipedia=1)},
    }


def test_two_classes_that_exchanged_a_ticker(tmp_path):
    """Class A was UA, then UAA; class C was UA.C, then UA. Both left before the first price: the
    file knows them as UAA and UA."""
    store = Compare(tmp_path)
    out = day("2025-06-02")
    store.page("A", *(Change(out, "remove", s) for s in ("UA", "UAA")), Change(out, "add", "A"))
    store.daily("A a 2026-01-02")
    store.run(4)
    store.file(
        "SPX",
        {"2025-01-31": "t-1 t-2", "2025-04-30": "t-1 t-2"},
        "t-1 class-a UAA",
        "t-2 class-c UA",
    )
    moved = rename("2025-03-03", "UA", "UAA"), rename("2025-03-03", "UA.C", "UA")
    for review in (moved, moved[::-1]):  # whatever the order of the two rows
        assert store.compare(corrections=review).by_year["SPX"] == {"2025": counts(2, by_ticker=2)}
    assert [pair[:2] for pair in store.names()["paired_by_ticker"]] == [
        ["UA", "class-a"], ["UA", "class-c"], ["UA.C", "class-c"], ["UAA", "class-a"]
    ]  # fmt: skip


# --- as the owner's store -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("rule", "wrong", "replaced", "pairs"),
    [(SPX, date(2018, 6, 30), "FLT", 150), (NDX, date(2016, 6, 30), "MAT", 40)],
    ids=["SPX", "NDX"],
)
def test_an_export_since_2015_on_a_store_that_starts_in_november_2026(
    tmp_path, rule, wrong, replaced, pairs
):
    """The acceptance: the real pages, Wikipedia's rows published since 2 November 2026 only, prices
    since January 2024, and an export with a composition a month since 2015, true but for one
    member on one date. That one is found, and nothing else. The Nasdaq-100 page has Fiserv as FI
    and Symantec as NLOK, tickers they changed again since: the S&P 500 renames say how."""
    code = rule.index_code
    listed = real(rule, "members", rule.members_title), real(rule, "changes", rule.changes_title)
    built = first_build(rule, *listed, SHIPPED, **SINCE_2015)
    store = Compare(tmp_path, rules=(rule,), since=date(2026, 11, 2))
    store.options["corrections"] = SHIPPED
    store.wiki.pages[rule.members_title] = real_page(f"{code.lower()}_members.html")
    store.wiki.pages[rule.changes_title] = real_page(f"{code.lower()}_changes.html")

    # who is who: a company goes by the last ticker it had; a ticker that changed hands is two
    def who(symbol: str, on: date) -> str:
        cut = {"CB": date(2016, 1, 15), "JCI": date(2016, 9, 6), "AGN": date(2015, 6, 15)}
        old = symbol in cut and on < cut[symbol]
        return f"old-{symbol}" if old else f"co-{company(symbol, on)}"

    prices, lines = date(2024, 1, 2), {}
    for start in sorted({prices, *(d for d in built.compositions if d > prices)}):
        for symbol in in_force(built, start):
            lines.setdefault((symbol, who(symbol, start)), [start, None])[1] = start
    open_ended = in_force(built, SINCE_2015["opened"])
    store.daily(
        *(
            f"{symbol} {held_by} {a}"
            + ("" if symbol in open_ended else f" {b + timedelta(days=1)}")
            for (symbol, held_by), (a, b) in lines.items()
        )
    )
    assert store.run(REPLAY).status == {code: built.status}
    assert min(store.held(code)) == date(2026, 11, 2)

    ends = [date(y, m, 1) - timedelta(days=1) for y in range(2015, 2027) for m in range(1, 13)]
    ends = [end for end in ends if SINCE_2015["since"] <= end <= date(2026, 11, 30)]
    members = {end: sorted({who(s, end) for s in in_force(built, end)}) for end in ends}
    true = who(replaced, wrong)
    members[wrong] = [m if m != true else "co-NOBODY" for m in members[wrong]]
    store.store.rows[INDEX_SNAPSHOTS] = pa.concat_tables(
        [store.store.read(INDEX_SNAPSHOTS), filed(code, members)]
    )
    everyone = sorted(set().union(*members.values()))
    named = known_as(*(f"{m} {m} {m.partition('-')[2].replace('.', '/')}" for m in everyone))
    store.store.add(INSTRUMENT_IDENTIFIERS, named, at(1))

    result = store.compare(now=REPLAY + timedelta(hours=2), write=True)
    assert (result.outcome, result.counts) == (
        "ok",
        {"compared": 143, "not_compared": 0, "identical": 142, "median": 0, "most": 2},
    )
    assert store.names(code)["differences"] == [
        {
            "date": str(wrong),
            "source": FILE,
            "only_file": [["co-NOBODY", "NOBODY"]],
            "file_without_instrument": [],
            "only_wikipedia": [replaced],
        }
    ]
    years = result.by_year[code]
    assert list(years) == [str(year) for year in range(2015, 2027)]
    assert years["2015"]["by_ticker"] > pairs and years["2026"]["by_ticker"] == 0
