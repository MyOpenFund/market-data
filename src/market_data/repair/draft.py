"""Turn orders ("this series, from this day to that one, times this factor") into the lines of a
repair file, against the stored rows. Pure: no store, no file.

An order must name its price series, its instrument and when the scan that found the fault read the
store: a ticker is never resolved here, two companies can share one. A scale must show: the closes
leave the price grid before the repair and are on it after (``grid``), and the move across each
end of the range must shrink. The evidence of every order, refused or not, is for the operator."""

from __future__ import annotations

import math
from bisect import bisect_left, bisect_right
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any

import pyarrow as pa
from open_data_store.contracts.standard.market import CORPORATE_ACTIONS, INSTRUMENT_IDENTIFIERS
from open_data_store.contracts.standard.market import PRICES as PRICES_CONTRACT
from open_data_store.market.asof import latest

from market_data.quality import CASH_ACTIONS
from market_data.repair.apply import REPAIR_BASIS, instruments_on
from market_data.repair.file import (
    ADD,
    PRICE_FIELDS,
    SET,
    SPIN_OFF,
    SPLIT,
    SPLIT_FIELDS,
    RepairLine,
)
from market_data.repair.grid import (
    GridRules,
    is_whole,
    may_be_right,
    shares,
    snap,
    was_right,
)

SCALES = ("scale", "level")
SPIN_VALUE = "spin_value"
NEW_SHARES = (SPLIT, "stock_dividend")  # what changes the number of shares held
ACTIONS = ("cash", "spin", "basis", "split", SPIN_VALUE)
REMOVALS = ("drop", "nosplit", "once")
NOT_REPAIRS = ("fx", "day", "hole", "rows")
KINDS = (*SCALES, *ACTIONS, *REMOVALS, *NOT_REPAIRS)
_IDENTITY = ("source_code", "source_symbol", "instrument_id", "as_of")


class OrderRefused(ValueError):
    def __init__(self, code: str, detail: Any = None) -> None:
        self.code, self.detail = code, detail
        super().__init__(code)


@dataclass(frozen=True)
class SpunOff:
    """The price series of a share spun off."""

    source_code: str
    source_symbol: str
    instrument_id: str

    @property
    def token(self) -> str:
        return f"{self.source_code}:{self.source_symbol}"


@dataclass(frozen=True)
class Order:
    """One entry of a fault list, with what a repair needs besides."""

    kind: str
    why: str
    source_code: str
    source_symbol: str
    instrument_id: str
    as_of: datetime
    start: date | None = None
    end: date | None = None
    day: date | None = None
    excluded: frozenset[date] = frozenset()
    factor: float | None = None
    fields: tuple[str, ...] = PRICE_FIELDS
    other_series: frozenset[str] = frozenset()
    reviewed_days: frozenset[date] = frozenset()
    evidence: str | None = None
    action_type: str | None = None
    action_seq: int | None = None
    amount: float | None = None  # of a spin_value without ``spun_off``; None: unknown
    spun_off: SpunOff | None = None
    shares_per_old: float | None = None
    again: bool = False  # the stored row is a repair's, and is to be repaired once more

    @property
    def token(self) -> str:
        return f"{self.source_code}:{self.source_symbol}"

    @property
    def reason(self) -> str:
        return self.why if self.evidence is None else f"{self.why} | {self.evidence}"


_KEYS = {
    "ticker", "cls", "kind", "why", "series", "from", "to", "day", "except", "factor", "count",
    *_IDENTITY, "fields", "other_series", "reviewed_days", "evidence", "action_type", "action_seq",
    "again", "amount", "spun_off", "shares_per_old",
}  # fmt: skip


_SPIN_KEYS = {"amount", "spun_off", "shares_per_old"}


def _positive(value: Any, name: str) -> float:
    number = isinstance(value, int | float) and not isinstance(value, bool)
    if not number or not math.isfinite(value) or value <= 0:
        raise ValueError(name)
    return float(value)


def _spin_value(raw: Mapping[str, Any]) -> dict[str, Any]:
    """The value of a spin-off, in one of its two forms: a stored share, or a source's word."""
    if raw["kind"] != SPIN_VALUE:
        if _SPIN_KEYS & set(raw):
            raise ValueError("a spin-off value in another kind")
        return {}
    seq = raw.get("action_seq")
    if not isinstance(seq, int) or isinstance(seq, bool):
        raise ValueError("action_seq")
    if raw.get("action_type") not in (None, SPIN_OFF):
        raise ValueError("action_type")
    if "amount" in raw:
        if raw.get("spun_off") is not None or raw.get("shares_per_old") is not None:
            raise ValueError("an amount and a share")
        if not isinstance(raw.get("evidence"), str) or not raw["evidence"].strip():
            raise ValueError("an amount needs its evidence")
        return {"amount": None if raw["amount"] is None else _positive(raw["amount"], "amount")}
    given = raw.get("spun_off")
    names = ("source_code", "source_symbol", "instrument_id")
    if (
        not isinstance(given, Mapping)
        or set(given) != set(names)
        or not all(isinstance(given[k], str) and given[k] for k in names)
    ):
        raise ValueError("spun_off")
    share = SpunOff(**given)
    if share.token == f"{raw['source_code']}:{raw['source_symbol']}":
        raise ValueError("spun_off is the share itself")
    if share.instrument_id == raw["instrument_id"]:
        raise ValueError("spun_off is the same company")
    return {
        "spun_off": share,
        "shares_per_old": _positive(raw.get("shares_per_old"), "shares_per_old"),
    }


def parse_order(raw: Any, now: datetime) -> Order:
    """``OrderRefused``: ``malformed_order``, ``identity_missing``, or a kind that is no repair."""
    if not isinstance(raw, Mapping) or raw.get("kind") not in KINDS:
        raise OrderRefused("malformed_order", "kind")
    if unknown := sorted(set(raw) - _KEYS):
        raise OrderRefused("malformed_order", f"unknown keys {unknown}")
    kind = raw["kind"]
    if kind in REMOVALS:
        raise OrderRefused("removal_not_supported")
    if kind in NOT_REPAIRS:
        raise OrderRefused("not_a_repair")
    if missing := [k for k in _IDENTITY if not raw.get(k)]:
        raise OrderRefused("identity_missing", missing)
    try:
        as_of = datetime.fromisoformat(raw["as_of"])
        if as_of.utcoffset() is None:
            raise ValueError("as_of needs a time zone")
        if as_of > now:
            raise ValueError("as_of is to come")
        if raw.get("series") not in (None, raw["source_symbol"]):
            raise ValueError("series and source_symbol differ")
        if not str(raw.get("why") or "").strip():
            raise ValueError("why is empty")

        def day(key: str) -> date | None:
            return date.fromisoformat(raw[key]) if raw.get(key) else None

        def days(key: str) -> frozenset[date]:
            return frozenset(date.fromisoformat(d) for d in raw.get(key) or ())

        factor = None if raw.get("factor") is None else float(raw["factor"])
        needs_factor = kind not in ("basis", SPIN_VALUE)
        if needs_factor != (factor is not None):
            raise ValueError("factor")
        if factor is not None and (not math.isfinite(factor) or factor <= 0 or factor == 1):
            raise ValueError("factor")
        chosen = tuple(raw.get("fields") or PRICE_FIELDS)
        if not set(chosen) <= set(PRICE_FIELDS) or "close" not in chosen:
            raise ValueError("fields must be prices, close included")
        order = Order(
            kind=kind,
            why=str(raw["why"]).strip(),
            source_code=raw["source_code"],
            source_symbol=raw["source_symbol"],
            instrument_id=raw["instrument_id"],
            as_of=as_of.astimezone(UTC),
            start=day("from"),
            end=day("to"),
            day=day("day"),
            excluded=days("except"),
            factor=factor,
            fields=chosen,
            other_series=frozenset(raw.get("other_series") or ()),
            reviewed_days=days("reviewed_days"),
            evidence=str(raw["evidence"]).strip() if raw.get("evidence") else None,
            action_type=raw.get("action_type"),
            action_seq=raw.get("action_seq"),
            again=raw.get("again") is True,
            **_spin_value(raw),
        )
        if kind in ACTIONS and order.day is None:
            raise ValueError("day")
        if kind in SCALES and order.start is None and order.end is None:
            raise ValueError("a range needs an end")
    except (TypeError, ValueError, AttributeError, OverflowError) as exc:
        raise OrderRefused("malformed_order", str(exc)) from None
    return order


@dataclass
class DraftResult:
    lines: list[RepairLine] = field(default_factory=list)
    refused: dict[int, str] = field(default_factory=dict)  # order number -> code
    evidence: list[dict[str, Any]] = field(default_factory=list)  # private


def carriers(ticker: str, source_code: str | None, identifiers: pa.Table) -> list[dict[str, Any]]:
    """Every instrument that carried ``ticker`` (plain or with an exchange), and its series."""
    rows = latest(identifiers, INSTRUMENT_IDENTIFIERS.natural_key).to_pylist()
    found = {
        r["instrument_id"]
        for r in rows
        if r["id_scheme"] == "ticker" and r["id_value"].split(" ")[0] == ticker
    }
    prefix = f"{source_code}:" if source_code else ""
    return [
        {
            "instrument_id": i,
            "series": sorted(
                {
                    r["id_value"]
                    for r in rows
                    if r["instrument_id"] == i
                    and r["id_scheme"] == "source_symbol"
                    and r["id_value"].startswith(prefix)
                }
            ),
        }
        for i in sorted(found)
    ]


def series_of(instrument_ids: Sequence[str], source_code: str, identifiers: pa.Table) -> list[str]:
    """The ``source_code`` symbols ever mapped to these instruments."""
    wanted, prefix = set(instrument_ids), f"{source_code}:"
    rows = latest(identifiers, INSTRUMENT_IDENTIFIERS.natural_key).to_pylist()
    return sorted(
        {
            r["id_value"].removeprefix(prefix)
            for r in rows
            if r["id_scheme"] == "source_symbol"
            and r["instrument_id"] in wanted
            and r["id_value"].startswith(prefix)
        }
    )


Series = dict[str, list[dict[str, Any]]]


def _in_range(order: Order, day: date) -> bool:
    return (order.start is None or day >= order.start) and (order.end is None or day <= order.end)


def _new_prices(
    order: Order, row: Mapping[str, Any], rules: GridRules
) -> tuple[dict[str, float], bool]:
    """The row's prices repaired, and whether they were put on the grid: all of them or none."""
    raw = {
        f: round(row[f] * order.factor, rules.decimals) for f in order.fields if row[f] is not None
    }
    if row["currency"] != rules.currency:
        return raw, False
    snapped = {f: snap(v, row["valid_date"], rules) for f, v in raw.items()}
    return (raw, False) if None in snapped.values() else (snapped, True)


def _prove_scale(
    order: Order, touched: Sequence[Mapping[str, Any]], rules: GridRules, note: dict[str, Any]
) -> None:
    foreign = any(r["currency"] != rules.currency for r in touched)
    note["shares"] = {}
    blind = is_whole(order.factor, rules) or foreign
    passed: dict[str, bool] = {}
    extremes = False  # a high or a low under the general limit
    failed = False
    for name in order.fields:
        pairs = [
            (r["valid_date"], r[name], r[name] * order.factor)
            for r in touched
            if r[name] is not None
        ]
        if not pairs:
            continue
        s = shares([] if foreign else pairs, rules)
        enough = s.informative >= rules.min_informative
        note["shares"][name] = {
            "informative": s.informative,
            "before": round(s.before, 3),
            "after": round(s.after, 3),
        }
        if not enough:
            blind = True
            continue
        passed[name] = s.after >= rules.min_on_after
        # A high or a low is one trade, and trades below the cent exist: fewer of them on the grid
        # is no reason to refuse when the opens and the closes are on it.
        if name in ("high", "low") and s.after >= rules.min_on_after_extremes:
            extremes |= not passed[name]
        else:
            failed |= not passed[name]
        failed |= not is_whole(order.factor, rules) and s.before > rules.max_on_before
    if failed or (extremes and not (passed.get("open") and passed.get("close"))):
        raise OrderRefused("scale_not_shown")
    if blind and order.evidence is None:
        raise OrderRefused("grid_cannot_tell")


def _move(
    before: float, after: float, actions: Sequence[Mapping[str, Any]], first: date, last: date
) -> float:
    """Log total return from ``before`` (close of ``first``) to ``after`` (close of ``last``), with
    the store's own actions in between."""
    held: dict[date, list[Mapping[str, Any]]] = defaultdict(list)
    for a in actions:
        if first < a["valid_date"] <= last:
            held[a["valid_date"]].append(a)
    owned, cash = 1.0, 0.0  # one share at first; its ex-dates in order, new shares before cash
    for day in sorted(held):
        old = owned
        for a in held[day]:
            if a["action_type"] in NEW_SHARES and a["ratio_old"] and a["ratio_new"]:
                owned *= a["ratio_new"] / a["ratio_old"]
        for a in held[day]:
            if a["amount"]:
                cash += a["amount"] * (owned if a["per_share_basis"] == "new_share" else old)
    return math.log((after * owned + cash) / before)


def _right_inside(
    order: Order,
    mine: Sequence[Mapping[str, Any]],
    actions: Sequence[Mapping[str, Any]],
    rules: GridRules,
) -> list[tuple[date, date]]:
    """Stretches of ``mine`` (days of the range next to each other in the series) that may already
    be right: as stored, the price moves by about the factor going in and back coming out, and the
    grid does not find it wrong in between. One that touches an end of ``mine`` shows on its edge.
    Also a single day the grid finds right as stored and wrong once multiplied, when the price moves
    by half the factor beside it: its own move may hide one side. Next to 1, where any move hides
    the factor, the grid alone."""
    size, sign = abs(math.log(order.factor)), math.copysign(1, math.log(order.factor))
    days = [r["valid_date"] for r in mine]
    moves = [
        sign * _move(a["close"], b["close"], actions, a["valid_date"], b["valid_date"])
        for a, b in zip(mine, mine[1:], strict=False)
    ]  # moves[k]: from day k to day k + 1
    right = [may_be_right(r["close"], r["valid_date"], rules, r["currency"]) for r in mine]
    hidden = size < rules.min_edge_log
    found = [
        (days[k], days[k])
        for k, r in enumerate(mine)
        if (hidden or any(abs(m) > size / 2 for m in moves[max(k - 1, 0) : k + 1]))
        and was_right(r["close"], r["close"] * order.factor, r["valid_date"], rules, r["currency"])
    ]
    for k in range(1, len(mine) - 1):
        if hidden or moves[k - 1] <= size / 2:
            continue
        for end in range(k, len(mine) - 1):
            if not right[end]:
                break
            if -moves[end] > size / 2:
                if (days[k], days[end]) not in found:
                    found.append((days[k], days[end]))
                break
    return sorted(found)


def _check_edges(
    order: Order,
    number: int,
    rows: Sequence[Mapping[str, Any]],
    actions: Sequence[Mapping[str, Any]],
    repaired: Mapping[tuple[str, date], tuple[int, float, float]],
    rules: GridRules,
    note: dict[str, Any],
) -> None:
    """Wherever a repaired close meets one of another scale, the repair must shrink the move."""
    note["edges"], note["right_inside"] = [], []
    open_edge = False
    stretch: list[Mapping[str, Any]] = []
    for row in (*rows, None):  # days of this order next to each other in the series
        owner = repaired.get((order.token, row["valid_date"])) if row is not None else None
        if owner is not None and owner[0] == number:
            stretch.append(row)
        elif stretch:
            for first, last in _right_inside(order, stretch, actions, rules):
                seen = any(first <= d <= last for d in order.reviewed_days)
                note["right_inside"].append(
                    {"first": first.isoformat(), "last": last.isoformat(), "reviewed": seen}
                )
            stretch = []
    for left, right in zip(rows, rows[1:], strict=False):
        days = (left["valid_date"], right["valid_date"])
        done = [repaired.get((order.token, d)) for d in days]
        owners = [None if x is None else x[0] for x in done]
        if number not in owners or owners[0] == owners[1]:
            continue
        closes = [
            r["close"] if x is None else x[1] for r, x in zip((left, right), done, strict=True)
        ]
        factors = [1.0 if x is None else x[2] for x in done]
        old = abs(_move(left["close"], right["close"], actions, *days))
        new = abs(_move(*closes, actions, *days))
        mine = days[0] if owners[0] == number else days[1]
        visible = abs(math.log(factors[0] / factors[1])) >= rules.min_edge_log
        closed = visible and new < old and new <= rules.max_edge_left
        reviewed = mine in order.reviewed_days
        note["edges"].append(
            {
                "day": mine.isoformat(),
                "move_before": round(old, 4),
                "move_after": round(new, 4),
                "visible": visible,
                "closed": closed,
                "reviewed": reviewed,
            }
        )
        open_edge |= not (closed or reviewed)
    if open_edge:
        raise OrderRefused("edge_not_closed")
    if any(not x["reviewed"] for x in note["right_inside"]):
        raise OrderRefused("jump_inside")
    if not note["edges"] and order.evidence is None:
        raise OrderRefused("no_edge")


def _line(order: Order, change: str, table: str, day: date, name: str, old, new, action=None):
    return RepairLine(
        change=change,
        table=table,
        source_code=order.source_code,
        source_symbol=order.source_symbol,
        instrument_id=order.instrument_id,
        valid_date=day,
        action_type=None if action is None else action[0],
        action_seq=None if action is None else action[1],
        field=name,
        old_value=old,
        new_value=new,
        reason=order.reason,
    )


def _check_store(order: Order, touched: Sequence[Mapping[str, Any]], identifiers) -> None:
    if any(r["known_at"] > order.as_of for r in touched):
        raise OrderRefused("changed_since_scan")
    # only a repair stamps a price or an action so; ``as_of`` is typed by hand and proves nothing
    if not order.again and any(r["known_at_basis"] == REPAIR_BASIS for r in touched):
        raise OrderRefused("row_already_repaired")
    days = [r["valid_date"] for r in touched] or [order.day]
    found = instruments_on(identifiers, [(order.token, d) for d in days])
    if any(i != order.instrument_id for i in found.values()):
        raise OrderRefused("instrument_mismatch")


def _check_other_series(
    order: Order, prices: Series, identifiers: pa.Table, ordered: set[str]
) -> None:
    looked_at = {order.source_symbol, *order.other_series, *ordered}
    others = {}
    for symbol in series_of([order.instrument_id], order.source_code, identifiers):
        token = f"{order.source_code}:{symbol}"
        days = [r["valid_date"] for r in prices.get(token, ()) if _in_range(order, r["valid_date"])]
        if symbol in looked_at or not days:
            continue
        found = instruments_on(identifiers, [(token, d) for d in days])
        mine = [d.isoformat() for d in days if found[(token, d)] == order.instrument_id]
        if mine:
            others[symbol] = {"days": len(mine), "first": min(mine), "last": max(mine)}
    if others:
        raise OrderRefused("range_spans_series", others)


def _split_shows(
    order: Order, rows: Sequence[Mapping[str, Any]], actions: Sequence[Mapping[str, Any]]
) -> bool:
    """The close of the day and the one before it differ by about the split, not by nothing."""
    days = [r["valid_date"] for r in rows]
    at = bisect_left(days, order.day)
    if not 0 < at < len(days) or days[at] != order.day:
        return False
    before, after = rows[at - 1], rows[at]
    move = _move(before["close"], after["close"], actions, days[at - 1], days[at])
    split = -math.log(order.factor)
    return abs(move - split) < abs(move)


def _action_lines(
    order: Order,
    actions: Sequence[Mapping[str, Any]],
    rows: Sequence[Mapping[str, Any]],
    identifiers: pa.Table,
    rules: GridRules,
) -> list[RepairLine]:
    table = CORPORATE_ACTIONS.name
    today = [r for r in actions if r["valid_date"] == order.day]
    if order.kind == "split":
        if any(r["action_type"] == SPLIT for r in today):
            raise OrderRefused("row_exists")
        _check_store(order, [], identifiers)
        if order.day not in order.reviewed_days and not _split_shows(order, rows, actions):
            raise OrderRefused("split_not_shown")
        key = (SPLIT, 0)
        ratios = dict(zip(SPLIT_FIELDS, (1.0, order.factor), strict=True))
        return [_line(order, ADD, table, order.day, f, None, v, key) for f, v in ratios.items()]
    wanted = order.action_type or (SPIN_OFF if order.kind == "spin" else None)
    if wanted is None or (order.kind == "spin") != (wanted == SPIN_OFF) and order.kind != "basis":
        raise OrderRefused("malformed_order", "action_type")
    matches = [
        r
        for r in today
        if r["action_type"] == wanted and order.action_seq in (None, r["action_seq"])
    ]
    if not matches:
        raise OrderRefused("row_missing")
    if len(matches) > 1:
        raise OrderRefused("several_actions", [r["action_seq"] for r in matches])
    (row,) = matches
    _check_store(order, matches, identifiers)
    name = "per_share_basis" if order.kind == "basis" else "amount"
    old = row[name]
    if old is None:
        raise OrderRefused("no_stored_value")
    new = "old_share" if order.kind == "basis" else round(old * order.factor, rules.decimals)
    if old == new:
        raise OrderRefused("already_right")
    key = (row["action_type"], row["action_seq"])
    return [_line(order, SET, table, order.day, name, old, new, key)]


def _valid(rows: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """The rows whose close is a price; a reader passes over the others."""
    return [r for r in rows if r["close"] and math.isfinite(r["close"]) and r["close"] > 0]


def _first_from(
    rows: Sequence[Mapping[str, Any]], day: date, rules: GridRules
) -> Mapping[str, Any]:
    """The first stored close on ``day`` or soon after."""
    rows = _valid(rows)
    at = bisect_left([r["valid_date"] for r in rows], day)
    if at == len(rows) or (rows[at]["valid_date"] - day).days > rules.max_first_close_days:
        raise OrderRefused("no_first_close")
    return rows[at]


def _spin_value_lines(
    order: Order,
    actions: Sequence[Mapping[str, Any]],
    by_series: Series,
    identifiers: pa.Table,
    rules: GridRules,
) -> list[RepairLine]:
    """One spin-off row gets its own value, or none; ``_check_days`` then judges the day."""
    key = (SPIN_OFF, order.action_seq)
    row = next(
        (
            r
            for r in actions
            if r["valid_date"] == order.day and (r["action_type"], r["action_seq"]) == key
        ),
        None,
    )
    if row is None:
        raise OrderRefused("row_missing")
    _check_store(order, [row], identifiers)
    currency = _first_from(by_series.get(order.token, ()), order.day, rules)["currency"]
    new = order.amount
    if order.spun_off is not None:
        if row["ratio_old"] and row["ratio_new"]:
            stored = row["ratio_new"] / row["ratio_old"]
            if abs(order.shares_per_old / stored - 1) > rules.whole_tolerance:
                raise OrderRefused("ratio_differs", stored)
        share = order.spun_off
        first = _first_from(by_series.get(share.token, ()), order.day, rules)
        if first["known_at"] > order.as_of:
            raise OrderRefused("changed_since_scan")
        at = (share.token, first["valid_date"])
        if instruments_on(identifiers, [at])[at] != share.instrument_id:
            raise OrderRefused("instrument_mismatch")
        if first["currency"] != currency:
            raise OrderRefused("other_currency")
        new = round(first["close"] * order.shares_per_old, rules.decimals)
    if new is not None and row["currency"] not in (None, currency):
        raise OrderRefused("other_currency")
    changes = {"amount": (row["amount"], new)}
    if new is not None:  # without a currency, a reader leaves the amount out
        changes["currency"] = (row["currency"], row["currency"] or currency)
    if order.spun_off is not None and row["per_share_basis"] is None:  # what was just computed
        changes["per_share_basis"] = (None, "old_share")
    table = CORPORATE_ACTIONS.name
    lines = [
        _line(order, SET, table, order.day, name, old, value, key)
        for name, (old, value) in changes.items()
        if old != value
    ]
    if not lines:
        raise OrderRefused("already_right")
    return lines


def _credited(actions: Iterable[Mapping[str, Any]], currency: str) -> list[dict[str, Any]]:
    """The actions as a reader applies them (``total_return``): no amount in another currency or
    in none, nor of a kind that pays nothing, nor without a basis beside new shares."""
    actions = list(actions)
    diluted = {a["valid_date"] for a in actions if a["action_type"] in NEW_SHARES}
    return [
        a
        if a["action_type"] in CASH_ACTIONS
        and a["currency"] == currency
        and (a["per_share_basis"] is not None or a["valid_date"] not in diluted)
        else {**a, "amount": None}
        for a in actions
    ]


def _check_days(
    orders: Mapping[int, Order], by_series: Series, acts: Series, out: DraftResult
) -> None:
    """The day of a spin-off value must move less with the file than without it, all its lines
    together: a value on the wrong row, or a wrong one, is seen in the closes."""
    lines: dict[str, list[RepairLine]] = defaultdict(list)
    for x in out.lines:
        lines[x.token].append(x)
    for n, order in orders.items():
        if order.kind != SPIN_VALUE or n in out.refused:
            continue
        stored = acts.get(order.token, [])
        repaired = {(r["valid_date"], r["action_type"], r["action_seq"]): dict(r) for r in stored}
        for x in lines[order.token]:
            key = (x.valid_date, x.action_type, x.action_seq)
            empty = dict.fromkeys(CORPORATE_ACTIONS.schema.names)
            row = repaired.setdefault(
                key, {**empty, "valid_date": x.valid_date, "action_type": x.action_type}
            )
            row[x.field] = x.new_value
        today = [r for (day, _, _), r in repaired.items() if day == order.day]
        note = out.evidence[n]
        note["without_value"] = sorted(
            r["action_seq"] for r in today if r["action_type"] == SPIN_OFF and r["amount"] is None
        )
        mine = repaired[(order.day, SPIN_OFF, order.action_seq)]
        if mine["amount"] is not None and any(r["action_type"] in NEW_SHARES for r in today):
            basis = mine["per_share_basis"]
            if basis is None:
                _refused(out, n, OrderRefused("basis_missing"))
                continue
            if order.spun_off is not None and basis != "old_share":  # what the order computes
                _refused(out, n, OrderRefused("basis_not_old_share"))
                continue
        rows = _valid(by_series[order.token])
        at = bisect_left([r["valid_date"] for r in rows], order.day)
        shown = False
        if 0 < at < len(rows):
            ends = [(r["close"], r["valid_date"]) for r in rows[at - 1 : at + 1]]
            (a, first), (b, last) = ends
            currency = rows[at]["currency"]
            before = _move(a, b, _credited(stored, currency), first, last)
            after = _move(a, b, _credited(repaired.values(), currency), first, last)
            note.update(move_before=round(before, 4), move_after=round(after, 4))
            shown = abs(after) < abs(before)
        if not shown and order.day not in order.reviewed_days:
            _refused(out, n, OrderRefused("value_not_shown"))


def _by_series(table: pa.Table) -> Series:
    out: Series = defaultdict(list)
    for r in table.to_pylist():
        out[f"{r['source_code']}:{r['source_symbol']}"].append(r)
    for rows in out.values():
        rows.sort(key=lambda r: r["valid_date"])
    return dict(out)


def _between(rows: Sequence[dict[str, Any]], order: Order) -> list[dict[str, Any]]:
    days = [r["valid_date"] for r in rows]
    lo = 0 if order.start is None else bisect_left(days, order.start)
    hi = len(days) if order.end is None else bisect_right(days, order.end)
    return [r for r in rows[lo:hi] if r["valid_date"] not in order.excluded]


def draft(
    raw_orders: Sequence[Any],
    prices: pa.Table,
    actions: pa.Table,
    identifiers: pa.Table,
    rules: GridRules | None = None,
    now: datetime | None = None,
) -> DraftResult:
    """Lines for every order, or the code each refused one got (then nothing may be written).

    ``prices`` and ``actions``: the latest stored rows of every series of the instruments concerned,
    in their contract's schema."""
    rules, now = rules or GridRules(), now or datetime.now(UTC)
    out = DraftResult()
    by_series, acts = _by_series(prices), _by_series(actions)
    orders: dict[int, Order] = {}
    for n, raw in enumerate(raw_orders):
        note: dict[str, Any] = {"order": n}
        out.evidence.append(note)
        try:
            orders[n] = parse_order(raw, now)
        except OrderRefused as exc:
            _refused(out, n, exc)
            if exc.code == "identity_missing" and raw.get("ticker"):
                note["carriers"] = carriers(raw["ticker"], raw.get("source_code"), identifiers)
    scales = {n: o for n, o in orders.items() if o.kind in SCALES}
    if scales and len(scales) < len(orders):
        for n in orders.keys() - scales.keys():
            _refused(out, n, OrderRefused("second_table"))
            del orders[n]

    ordered: dict[tuple[str, str], set[str]] = defaultdict(set)
    touched: dict[int, list[dict[str, Any]]] = {}
    repaired: dict[tuple[str, date], tuple[int, float, float]] = {}
    values: dict[int, list[tuple[dict[str, Any], dict[str, float]]]] = defaultdict(list)
    for n, o in scales.items():
        ordered[(o.source_code, o.instrument_id)].add(o.source_symbol)
        touched[n] = _between(by_series.get(o.token, ()), o)
        off_grid = 0
        for row in touched[n]:
            new, on_grid = _new_prices(o, row, rules)
            off_grid += not on_grid
            values[n].append((row, new))
            if (o.token, row["valid_date"]) in repaired:
                out.refused.setdefault(n, "overlapping_orders")
            repaired[(o.token, row["valid_date"])] = (n, new["close"], o.factor)
        out.evidence[n].update(rows=len(touched[n]), not_rounded=off_grid)

    cells: set[tuple] = set()  # (stored row, field) of the action lines so far
    for n, o in orders.items():
        note = out.evidence[n]
        try:
            if n in out.refused:
                raise OrderRefused(out.refused[n])
            if o.kind not in SCALES:
                mine = acts.get(o.token, ())
                if o.kind == SPIN_VALUE:
                    lines = _spin_value_lines(o, mine, by_series, identifiers, rules)
                else:
                    lines = _action_lines(o, mine, by_series.get(o.token, ()), identifiers, rules)
                if cells.intersection((x.row_key, x.field) for x in lines):
                    raise OrderRefused("overlapping_orders")
                cells.update((x.row_key, x.field) for x in lines)
                out.lines += lines
                continue
            if not touched[n]:
                raise OrderRefused("row_missing")
            held = {r["valid_date"] for r in by_series[o.token]}
            if not (o.excluded | o.reviewed_days) <= held:
                raise OrderRefused("day_not_stored")
            _check_store(o, touched[n], identifiers)
            _check_other_series(
                o, by_series, identifiers, ordered[(o.source_code, o.instrument_id)]
            )
            _prove_scale(o, touched[n], rules, note)
            _check_edges(o, n, by_series[o.token], acts.get(o.token, ()), repaired, rules, note)
            for row, new in values[n]:
                out.lines += [
                    _line(o, SET, PRICES_CONTRACT.name, row["valid_date"], f, row[f], v)
                    for f, v in new.items()
                    if v != row[f]
                ]
        except OrderRefused as exc:
            _refused(out, n, exc)
    _check_days(orders, by_series, acts, out)
    if out.refused:
        out.lines = []
    return out


def _refused(out: DraftResult, n: int, exc: OrderRefused) -> None:
    out.refused[n] = exc.code
    out.evidence[n]["refused"] = exc.code
    if exc.detail is not None:
        out.evidence[n]["detail"] = exc.detail
