"""SEC fund readers (chantier 6): N-CEN data sets, series/class file, tickers, submissions."""

import io
import json
import zipfile
from datetime import date

import httpx
import pytest

from market_data.resolve.sec_funds import (
    SEC_MAX_RPS,
    SecArchive,
    SecClient,
    form_types,
    parse_company_tickers,
    parse_ncen,
    parse_series_classes,
    user_agent_from_env,
)

UA = "Test Agent test@example.org"


def _ncen_zip(fund_rows, submissions):
    cols = ["ACCESSION_NUMBER", "SERIES_ID", "FUND_NAME", "LEI", "IS_ETF", "IS_INDEX",
            "IS_MULTI_INVERSE_INDEX", "IS_RELYON_RULE_18F_4C2"]  # fmt: skip
    head = "\t".join(cols) + "\n"
    sub_head = "ACCESSION_NUMBER\tSUBMISSION_TYPE\tFILING_DATE\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("FUND_REPORTED_INFO.tsv", head + "".join("\t".join(r) + "\n" for r in fund_rows))
        z.writestr("SUBMISSION.tsv", sub_head + "".join("\t".join(r) + "\n" for r in submissions))
    return buf.getvalue()


def test_sec_max_rps():
    assert SEC_MAX_RPS == 10


@pytest.mark.parametrize("env", [{}, {"MOF_SEC_USER_AGENT": "  "}])
def test_user_agent_required(env):
    with pytest.raises(ValueError, match="MOF_SEC_USER_AGENT") as exc:
        user_agent_from_env(env)
    assert "  " not in str(exc.value)


def test_user_agent_read():
    assert user_agent_from_env({"MOF_SEC_USER_AGENT": f" {UA} "}) == UA


def test_rate_limit_and_user_agent(tmp_path):
    seen, now = [], [0.0]

    def handler(request):
        seen.append((now[0], request.headers["User-Agent"]))
        return httpx.Response(200, json={"filings": {"recent": {"form": ["10-K"]}}})

    client = SecClient(
        UA,
        archive=SecArchive(tmp_path),
        transport=httpx.MockTransport(handler),
        clock=lambda: now[0],
        sleep=lambda s: now.__setitem__(0, now[0] + s),
    )
    for _ in range(25):
        client.fetch_submissions("0000884394")
    times = [t for t, _ in seen]
    assert all(ua == UA for _, ua in seen)
    assert all(b - a >= 1 / SEC_MAX_RPS - 1e-9 for a, b in zip(times, times[1:], strict=False))


def test_archive_before_parse(tmp_path):
    client = SecClient(
        UA,
        archive=SecArchive(tmp_path),
        transport=httpx.MockTransport(lambda r: httpx.Response(200, content=b"not a zip")),
        sleep=lambda s: None,
    )
    data = client.fetch_ncen("2026q2")
    assert list((tmp_path / "sec" / "ncen").glob("*.bin"))
    with pytest.raises(ValueError, match="N-CEN"):
        parse_ncen(data)


def test_http_error_raises_without_body(tmp_path):
    client = SecClient(
        UA,
        archive=SecArchive(tmp_path),
        transport=httpx.MockTransport(lambda r: httpx.Response(403, text="secret page")),
        sleep=lambda s: None,
    )
    with pytest.raises(RuntimeError, match="403") as exc:
        client.fetch_series_classes(2026)
    assert "secret page" not in str(exc.value)


def test_parse_ncen_latest_filing_wins():
    data = _ncen_zip(
        [
            ["0001-26-000001", "S000001", "Fund A", "LEIOLD", "Y", "Y", "N", "N"],
            ["0001-26-000002", "S000001", "Fund A", "LEINEW", "Y", "N", "N", "N"],
            ["0001-26-000003", "S000002", "Fund B", "", "N", "", "", ""],
        ],
        [
            ["0001-26-000001", "N-CEN", "15-JAN-2026"],
            ["0001-26-000002", "N-CEN/A", "20-FEB-2026"],
            ["0001-26-000003", "N-CEN", "01-MAR-2026"],
        ],
    )
    got = {r["series_id"]: r for r in parse_ncen(data).to_pylist()}
    assert got["S000001"]["lei"] == "LEINEW"
    assert got["S000001"]["is_index"] is False
    assert got["S000001"]["filing_date"] == date(2026, 2, 20)
    assert got["S000002"]["is_etf"] is False
    assert got["S000002"]["lei"] is None
    assert got["S000002"]["relies_18f4_leverage"] is None


def test_parse_series_classes():
    csv = (
        b'"Reporting File Number","CIK Number","Entity Name","Series ID","Series Name",'
        b'"Class ID","Class Name","Class Ticker"\n'
        b'"811-1","0001100663","Trust","S000004310","Fund","C000012080","Shares","TLT"\n'
        b'"811-1","0001100663","Trust","S000004311","Fund 2","C000012081","Shares",""\n'
    )
    rows = parse_series_classes(csv).to_pylist()
    assert rows == [
        {"cik": "0001100663", "series_id": "S000004310", "class_id": "C000012080", "ticker": "TLT"}
    ]


def test_parse_company_tickers():
    body = json.dumps({"0": {"cik_str": 884394, "ticker": "SPY", "title": "SPDR S&P 500"}}).encode()
    assert parse_company_tickers(body) == {"SPY": "0000884394"}


def test_form_types():
    subs = {"filings": {"recent": {"form": ["10-K", "10-Q", "10-K", "8-K"]}}}
    assert form_types(subs) == {"10-K", "10-Q", "8-K"}
    assert "N-CEN" not in form_types(subs)


# --- review fixes (Fable, B1–B3) -----------------------------------------------------------------


def _zip(files):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, text in files.items():
            z.writestr(name, text)
    return buf.getvalue()


_FRI_COLS = ["ACCESSION_NUMBER", "SERIES_ID", "FUND_NAME", "LEI", "IS_ETF", "IS_INDEX",
             "IS_MULTI_INVERSE_INDEX", "IS_RELYON_RULE_18F_4C2"]  # fmt: skip
_SUB = "ACCESSION_NUMBER\tCIK\tSUBMISSION_TYPE\tFILING_DATE\tREPORT_ENDING_PERIOD\n"


def test_ncen_missing_flag_column_raises():  # review 3
    cols = [c for c in _FRI_COLS if c != "IS_RELYON_RULE_18F_4C2"]
    data = _zip({"FUND_REPORTED_INFO.tsv": "\t".join(cols) + "\nA1\tS1\tF\t\tY\tY\tN\n",
                 "SUBMISSION.tsv": _SUB + "A1\t1\tN-CEN\t2026-01-15\t2025-12-31\n"})  # fmt: skip
    with pytest.raises(ValueError, match="IS_RELYON_RULE_18F_4C2"):
        parse_ncen(data)


def test_ncen_quote_in_a_name_is_literal():  # review 4
    rows = 'A1\tS1\t"Quoted Fund\tL1\tY\tY\tN\tN\nA2\tS2\tFund B\tL2\tY\tN\tN\tN\n'
    data = _zip({"FUND_REPORTED_INFO.tsv": "\t".join(_FRI_COLS) + "\n" + rows,
                 "SUBMISSION.tsv": _SUB + "A1\t1\tN-CEN\t2026-01-15\t2025-12-31\n"
                                          "A2\t2\tN-CEN\t2026-01-16\t2025-12-31\n"})  # fmt: skip
    got = {r["series_id"]: r for r in parse_ncen(data).to_pylist()}
    assert got["S1"]["accession"] == "A1" and got["S2"]["accession"] == "A2"
    assert got["S2"]["fund_name"] == "Fund B"


def test_ncen_latest_report_period_wins_over_late_amendment():  # review minor
    rows = "A1\tS1\tF\tOLD\tY\tY\tN\tN\nA2\tS1\tF\tNEW\tY\tY\tN\tN\n"
    data = _zip({"FUND_REPORTED_INFO.tsv": "\t".join(_FRI_COLS) + "\n" + rows,
                 "SUBMISSION.tsv": _SUB + "A1 \t1\tN-CEN/A\t2026-03-01\t2024-12-31\n"
                                          "A2\t1\tN-CEN\t2026-01-15\t2025-12-31\n"})  # fmt: skip
    assert parse_ncen(data).to_pylist()[0]["lei"] == "NEW"


def test_ncen_uit_ciks():  # review 1: positive UIT evidence
    from market_data.resolve.sec_funds import parse_ncen_uit_ciks

    data = _zip({"FUND_REPORTED_INFO.tsv": "\t".join(_FRI_COLS) + "\n",
                 "SUBMISSION.tsv": _SUB + "A1\t884394\tN-CEN\t2026-01-15\t2025-12-31\n"
                                          "A2\t1067839\tN-CEN\t2026-01-15\t2025-12-31\n",
                 "UIT.tsv": "ACCESSION_NUMBER\tUIT_NAME\nA1\tTrust A\n"})  # fmt: skip
    assert parse_ncen_uit_ciks(data) == {"0000884394"}


def test_series_classes_cp1252_fallback():  # review minor
    csv = ('"CIK Number","Series ID","Class ID","Class Ticker","Entity Name"\n'
           '"1","S1","C1","ABC","Soci\xe9t\xe9"\n').encode("cp1252")  # fmt: skip
    assert parse_series_classes(csv).to_pylist()[0]["ticker"] == "ABC"
