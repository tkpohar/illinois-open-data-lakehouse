"""The 311-response notebook against a pure-Python reference on synthetic requests."""

import json
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from lakehouse import cli
from lakehouse.analysis import NOTEBOOKS, service_response
from lakehouse.analysis import notebook as nbk

ROOT = Path(__file__).resolve().parents[1]
NB = service_response.NOTEBOOK
COMMITTED = ROOT / "notebooks" / "311_response_by_department.ipynb"
START = datetime(2026, 1, 1, 8, 0)
SLA = 72


def _requests():
    """(sr_number, department, type, status, is_duplicate, created, closed, hours)."""
    rows = []

    def add(dept, typ, status, created, hours=None, dup=False, closed=None):
        if hours is not None and closed is None:
            closed = created + timedelta(hours=hours)
        rows.append((f"SR{len(rows):05d}", dept, typ, status, dup, created, closed, hours))

    for i in range(60):  # FAST: everything completed quickly
        add("FAST", "Graffiti" if i % 2 else "Pothole", "COMPLETED",
            START + timedelta(hours=30 * i), hours=5 + i % 10)
    for i in range(60):  # BACKLOG: half completed in 20h, half still open
        created = START + timedelta(hours=29 * i)
        if i % 2:
            add("BACKLOG", "Tree Trim", "OPEN", created)
        else:
            add("BACKLOG", "Tree Trim", "COMPLETED", created, hours=20)
    for i in range(40):  # SLOW: 100-200h, plus quick cancellations
        add("SLOW", "Rodent Baiting", "COMPLETED", START + timedelta(hours=40 * i),
            hours=100 + 2.5 * i)
    for i in range(5):
        add("SLOW", "Rodent Baiting", "CANCELED", START + timedelta(hours=50 * i), hours=1)
    for i in range(3):
        add("TINY", "Other", "COMPLETED", START + timedelta(days=i), hours=1)
    for _ in range(10):  # duplicates: extreme values that must not count
        add("FAST", "Pothole", "OPEN", START, dup=True)
    add("FAST", "Pothole", "COMPLETED", START + timedelta(days=3), hours=None,
        closed=START)  # closed before created: hours unknown
    add("FAST", "Pothole", "UNKNOWN", START + timedelta(days=4))
    add("FAST", "Pothole", "OPEN", None)  # no created date
    return rows


AS_OF = max(t for r in _requests() for t in (r[5], r[6]) if t is not None)


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect(":memory:")
    c.execute("CREATE SCHEMA gold")
    c.execute("""CREATE TABLE gold.fact_service_requests (
        sr_number VARCHAR, owner_department VARCHAR, sr_type VARCHAR, status VARCHAR,
        is_duplicate BOOLEAN, created_at TIMESTAMP, closed_at TIMESTAMP,
        resolution_hours DOUBLE, last_modified_at TIMESTAMP)""")
    c.executemany("INSERT INTO gold.fact_service_requests VALUES (?,?,?,?,?,?,?,?,?)",
                  [(*r, r[6] or r[5]) for r in _requests()])
    yield c
    c.close()


@pytest.fixture(scope="module")
def run(con):
    return nbk.execute(NB, con)


def _quantile(values, q):
    """Linear interpolation between closest ranks, like quantile_cont."""
    xs = sorted(values)
    pos = (len(xs) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (pos - lo)


def _reference(rows, sla=SLA):
    out = {}
    real = [r for r in rows if not r[4] and r[5] is not None]
    for dept in sorted({r[1] for r in real}):
        mine = [r for r in real if r[1] == dept]
        done = [r[7] for r in mine if r[3] == "COMPLETED" and r[7] is not None]
        eligible = [r for r in mine if r[5] <= AS_OF - timedelta(hours=sla)
                    and (r[3] == "OPEN" or (r[3] == "COMPLETED" and r[7] is not None))]
        within = [r for r in eligible if r[3] == "COMPLETED" and r[7] <= sla]
        out[dept] = {
            "requests": len(mine), "open": sum(r[3] == "OPEN" for r in mine),
            "completed": len(done),
            "median_hours": round(_quantile(done, 0.5), 1) if done else None,
            "p90_hours": round(_quantile(done, 0.9), 1) if done else None,
            "sla_eligible": len(eligible),
            "sla_pct": round(100 * len(within) / len(eligible), 1) if eligible else None,
            "naive_sla_pct": (round(100 * sum(h <= sla for h in done) / len(done), 1)
                              if done else None),
        }
    return out


def test_coverage_counts_everything(run):
    (row,) = run["coverage"].as_dicts()
    rows = _requests()
    assert row["requests"] == len(rows)
    assert row["duplicates"] == 10 and row["departments"] == 4
    assert row["as_of"] == AS_OF
    assert row["unknown_status"] == 1 and row["canceled"] == 5


def test_departments_match_the_reference(run):
    got = {r["department"]: r for r in run["departments"].as_dicts()}
    ref = _reference(_requests())
    assert set(got) == {"FAST", "BACKLOG", "SLOW"}  # TINY is below min_requests
    for dept, expected in ref.items():
        if dept == "TINY":
            continue
        for key, value in expected.items():
            assert got[dept][key] == value, (dept, key)
    assert list(got) == ["FAST", "BACKLOG", "SLOW"]  # by requests, descending


def test_open_backlog_lowers_sla_but_not_the_naive_rate(run):
    got = {r["department"]: r for r in run["departments"].as_dicts()}
    assert got["BACKLOG"]["naive_sla_pct"] == 100
    assert got["BACKLOG"]["sla_pct"] < 60
    assert got["FAST"]["sla_pct"] == 100 and got["SLOW"]["sla_pct"] == 0
    assert got["SLOW"]["canceled_pct"] == round(100 * 5 / 45, 1)
    assert got["SLOW"]["median_hours"] > 100  # quick cancellations are not responses


def test_sla_hours_parameter(con):
    got = {r["department"]: r for r in nbk.execute(NB, con, {"sla_hours": 150})
           ["departments"].as_dicts()}
    ref = _reference(_requests(), sla=150)
    assert got["SLOW"]["sla_pct"] == ref["SLOW"]["sla_pct"]
    assert 0 < got["SLOW"]["sla_pct"] < 100


def test_backlog_ages(run):
    (row,) = [r for r in run["backlog"].as_dicts() if r["department"] == "BACKLOG"]
    ages = [(AS_OF - r[5]).total_seconds() / 86400 for r in _requests()
            if r[1] == "BACKLOG" and r[3] == "OPEN"]
    assert row["open"] == len(ages) == 30
    assert row["under_3_days"] == sum(a < 3 for a in ages)
    assert row["over_30_days"] == sum(a >= 30 for a in ages)
    assert (row["under_3_days"] + row["days_3_to_7"] + row["days_7_to_30"]
            + row["over_30_days"]) == 30
    assert row["median_age_days"] == round(_quantile(ages, 0.5), 1)
    assert row["oldest_days"] == round(max(ages), 1)
    assert "FAST" not in {r["department"] for r in run["backlog"].as_dicts()}


def test_monthly_rows_add_up(run):
    rows = run["monthly"].as_dicts()
    assert {r["department"] for r in rows} == {"FAST", "BACKLOG", "SLOW"}
    by_dept = {}
    for r in rows:
        by_dept[r["department"]] = by_dept.get(r["department"], 0) + r["requests"]
    ref = _reference(_requests())
    assert by_dept == {d: ref[d]["requests"] for d in by_dept}
    assert [r["month"] for r in rows if r["department"] == "SLOW"] == sorted(
        r["month"] for r in rows if r["department"] == "SLOW")


def test_slowest_types(run, con):
    rows = run["slowest_types"].as_dicts()
    assert rows[0]["request_type"] == "Rodent Baiting"
    medians = [r["median_hours"] for r in rows]
    assert medians == sorted(medians, reverse=True)
    assert len(nbk.execute(NB, con, {"top": 1})["slowest_types"].rows) == 1


# --- exports and CLI ------------------------------------------------------------------


def test_committed_notebook_is_up_to_date():
    assert COMMITTED.read_text() == nbk.to_ipynb(NB), (
        "regenerate: lakehouse analysis 311-response --ipynb "
        "notebooks/311_response_by_department.ipynb")


def test_ipynb_code_gives_the_same_rows(con, run, tmp_path):
    db = tmp_path / "sr.duckdb"
    con.execute(f"ATTACH '{db}' AS out")
    con.execute("CREATE SCHEMA out.gold")
    con.execute("CREATE TABLE out.gold.fact_service_requests AS "
                "SELECT * FROM gold.fact_service_requests")
    con.execute("DETACH out")
    source = nbk.to_ipynb(NB).replace(json.dumps("data/lakehouse.duckdb")[1:-1], str(db))
    ns = nbk.run_ipynb_cells(source, {})
    try:
        for name, result in run.results.items():
            assert ns[name].fetchall() == result.rows, name
    finally:
        ns["con"].close()


def test_cli_on_the_fixture_pipeline(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["run", "--fixtures", "--db", db, "--no-alerts"]) == 0
    capsys.readouterr()
    assert cli.main(["analysis", "311-response", "--db", db, "--min-requests", "0",
                     "--json"]) == 0
    res = json.loads(capsys.readouterr().out)["results"]
    assert res["coverage"][0]["requests"] == 4 and res["coverage"][0]["duplicates"] == 1
    depts = {r["department"]: r for r in res["departments"]}
    assert depts["CDOT - DEPARTMENT OF TRANSPORTATION"]["median_hours"] == 54.5
    assert res["backlog"][0]["department"] == "STREETS AND SANITATION"


def test_cli_rejects_another_notebooks_options(tmp_path, caplog):
    assert cli.main(["analysis", "311-response", "--db", str(tmp_path / "x.duckdb"),
                     "--min-crimes", "0"]) == 2
    assert "311-response does not take --min-crimes" in caplog.text
    assert set(NOTEBOOKS) == {"crime-trends", "311-response"}
