"""The 311-vs-crime notebook against a pure-Python reference on synthetic areas."""

import json
import math
from collections import defaultdict
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import duckdb
import pytest

from lakehouse import cli
from lakehouse.analysis import NOTEBOOKS, requests_vs_crime
from lakehouse.analysis import notebook as nbk

ROOT = Path(__file__).resolve().parents[1]
NB = requests_vs_crime.NOTEBOOK
COMMITTED = ROOT / "notebooks" / "311_vs_crime_by_community_area.ipynb"

CRIME_FIRST, CRIME_LAST = date(2024, 12, 1), date(2025, 4, 10)
SR_FIRST, SR_LAST = date(2025, 1, 1), date(2025, 5, 31)
AREAS = list(range(1, 13))  # community areas 1..12; area k is "size" k
NO_REQUESTS_AREA = 13       # crimes only
SHOCK = {(3, 2), (7, 3), (11, 1)}  # (area, month): busier month in both datasets


def half_up(x, digits=2):
    return float(Decimal(repr(x)).quantize(Decimal(1).scaleb(-digits), ROUND_HALF_UP))


def _days(first, last):
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def _crime_rows():
    rows = []
    for day in _days(CRIME_FIRST, CRIME_LAST):
        for area in [*AREAS, NO_REQUESTS_AREA]:
            n = area + (3 if (area, day.month) in SHOCK else 0) + (day.day % 3)
            violent = n // 4 if area % 2 else n // 2
            rows.append((int(day.strftime("%Y%m%d")), day, area, area, n, violent,
                         n - violent))
        rows.append((int(day.strftime("%Y%m%d")), day, -1, None, 5, 1, 4))  # no area
    return rows


def _request_rows():
    rows = []

    def add(day, loc, typ, dup=False):
        rows.append((f"SR{len(rows)}", loc, typ, dup,
                     datetime(day.year, day.month, day.day, 9)))

    for day in _days(SR_FIRST, SR_LAST):
        for area in AREAS:
            for _ in range(area // 2 + (2 if (area, day.month) in SHOCK else 0)):
                add(day, area, "Graffiti Removal")          # rises with crime
            if day.day % 4 == 0:
                for _ in range(13 - area):
                    add(day, area, "Pothole in Street")     # falls with crime
        add(day, 99, "Graffiti Removal")                    # location without an area
        add(day, 1, "Graffiti Removal", dup=True)           # duplicate
    return rows


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect(":memory:")
    c.execute("CREATE SCHEMA gold")
    c.execute("""CREATE TABLE gold.agg_daily_crime_by_community_area (
        date_key INTEGER, date DATE, community_area_key INTEGER, community_area INTEGER,
        crimes BIGINT, violent_crimes BIGINT, property_crimes BIGINT)""")
    c.executemany("INSERT INTO gold.agg_daily_crime_by_community_area VALUES "
                  "(?,?,?,?,?,?,?)", _crime_rows())
    c.execute("CREATE TABLE gold.dim_community_area AS SELECT range AS community_area_key, "
              "range AS community_area, 'Area ' || range AS name FROM range(1, 14)")
    c.execute("CREATE TABLE gold.dim_location AS SELECT range AS location_key, "
              "CAST(range AS INTEGER) AS community_area FROM range(1, 14) "
              "UNION ALL SELECT 99, NULL")
    c.execute("""CREATE TABLE gold.fact_service_requests (sr_number VARCHAR,
        location_key INTEGER, sr_type VARCHAR, is_duplicate BOOLEAN,
        created_at TIMESTAMP)""")
    c.executemany("INSERT INTO gold.fact_service_requests VALUES (?,?,?,?,?)",
                  _request_rows())
    yield c
    c.close()


@pytest.fixture(scope="module")
def run(con):
    return nbk.execute(NB, con)


# --- reference ------------------------------------------------------------------------

FIRST, LAST = max(CRIME_FIRST, SR_FIRST), min(CRIME_LAST, SR_LAST)


def _in_period(day):
    return FIRST <= day <= LAST


def _area_totals():
    crimes, violent, requests = defaultdict(int), defaultdict(int), defaultdict(int)
    for r in _crime_rows():
        if r[2] != -1 and _in_period(r[1]):
            crimes[r[3]] += r[4]
            violent[r[3]] += r[5]
    for r in _request_rows():
        if not r[3] and r[1] != 99 and _in_period(r[4].date()):
            requests[r[1]] += 1
    areas = sorted(set(crimes) | set(requests))
    return areas, crimes, violent, requests


def _pearson(xs, ys):
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    return sxy / math.sqrt(sxx * syy)


def _ranks(xs):
    order = sorted(xs)
    first = {}
    for i, x in enumerate(order, start=1):
        first.setdefault(x, i)
    return [first[x] + (order.count(x) - 1) / 2 for x in xs]


def _spearman(xs, ys):
    return _pearson(_ranks(xs), _ranks(ys))


def _fisher(r, n):
    z = 0.5 * math.log((1 + r) / (1 - r))
    return math.tanh(z - 1.96 / math.sqrt(n - 3)), math.tanh(z + 1.96 / math.sqrt(n - 3))


# --- tests ----------------------------------------------------------------------------


def test_coverage_uses_the_common_period(run):
    (row,) = run["coverage"].as_dicts()
    assert (row["crime_first_day"], row["crime_last_day"]) == (CRIME_FIRST, CRIME_LAST)
    assert (row["requests_first_day"], row["requests_last_day"]) == (SR_FIRST, SR_LAST)
    assert (row["first_day"], row["last_day"], row["overlap"]) == (FIRST, LAST, True)
    assert row["days"] == (LAST - FIRST).days + 1
    areas, crimes, _, requests = _area_totals()
    assert row["crimes"] == sum(crimes.values())
    assert row["requests"] == sum(requests.values())
    assert row["crimes_without_area"] == 5 * row["days"]
    assert row["requests_without_area"] == row["days"]
    assert row["areas"] == len(areas) == 13


def test_areas_table(run):
    rows = run["areas"].as_dicts()
    _, crimes, _, requests = _area_totals()
    assert [r["community_area"] for r in rows][:2] == [13, 12]  # most crimes first
    by_area = {r["community_area"]: r for r in rows}
    assert by_area[13]["requests"] == 0 and by_area[13]["request_rank"] == 13
    assert by_area[5]["requests_per_crime"] == half_up(requests[5] / crimes[5])
    assert by_area[5]["area"] == "Area 5"


def test_correlations_match_the_reference(run):
    (row,) = run["correlation"].as_dicts()
    areas, crimes, violent, requests = _area_totals()
    xs, ys = [crimes[a] for a in areas], [requests[a] for a in areas]
    assert row["areas"] == len(areas)
    assert row["pearson"] == half_up(_pearson(xs, ys))
    assert row["pearson_log"] == half_up(_pearson([math.log(1 + x) for x in xs],
                                                  [math.log(1 + y) for y in ys]))
    rho = _spearman(xs, ys)
    assert row["spearman"] == half_up(rho)
    low, high = _fisher(rho, len(areas))
    assert (row["spearman_low"], row["spearman_high"]) == (half_up(low), half_up(high))
    assert row["spearman_violent"] == half_up(_spearman([violent[a] for a in areas], ys))
    assert row["spearman"] > 0.5  # bigger areas have more of both


@pytest.mark.parametrize("r", [1.0, 1.0 - 1e-12, 1.0 + 1e-12, -1.0, -1.0 + 1e-12,
                               -1.0 - 1e-12])
def test_interval_of_a_perfect_correlation_is_the_point(r):
    expr = requests_vs_crime._fisher("r", "n")
    row = duckdb.execute(f"SELECT {expr} FROM (SELECT ?::DOUBLE AS r, 13 AS n)",
                         [r]).fetchone()
    assert row == (math.copysign(1.0, r), math.copysign(1.0, r))


def test_interval_matches_fisher_and_needs_four_pairs():
    expr = requests_vs_crime._fisher("r", "n")
    low, high = duckdb.execute(f"SELECT {expr} FROM (SELECT 0.5 AS r, 20 AS n)").fetchone()
    assert (half_up(low, 6), half_up(high, 6)) == tuple(half_up(x, 6) for x in _fisher(0.5, 20))
    assert duckdb.execute(f"SELECT {expr} FROM (SELECT 0.5 AS r, 3 AS n)").fetchone() == (
        None, None)


def test_too_few_areas_reports_nothing(con):
    (row,) = nbk.execute(NB, con, {"min_areas": 50})["correlation"].as_dicts()
    assert row["areas"] == 13 and row["spearman"] is None and row["pearson"] is None


def test_by_type_separates_rising_and_falling_types(run):
    rows = {r["request_type"]: r for r in run["by_type"].as_dicts()}
    areas, crimes, _, _ = _area_totals()
    counts = defaultdict(lambda: defaultdict(int))
    for r in _request_rows():
        if not r[3] and r[1] != 99 and _in_period(r[4].date()):
            counts[r[2]][r[1]] += 1
    for typ, row in rows.items():
        ys = [counts[typ][a] for a in areas]
        assert row["requests"] == sum(ys) and row["areas"] == len(areas)
        assert row["areas_with_type"] == sum(1 for y in ys if y)
        assert row["spearman"] == half_up(_spearman([crimes[a] for a in areas], ys))
    assert rows["Graffiti Removal"]["spearman"] > 0 > rows["Pothole in Street"]["spearman"]
    # Pothole falls exactly with area size: a perfect rank correlation, whose interval is
    # the point itself however the floating-point sum comes out
    pothole = rows["Pothole in Street"]
    assert (pothole["spearman"], pothole["spearman_low"], pothole["spearman_high"]) == (
        -1.0, -1.0, -1.0)
    assert list(rows) == ["Graffiti Removal", "Pothole in Street"]  # by spearman


def test_within_area_correlation_removes_area_and_month_effects(run):
    (row,) = run["within_areas"].as_dicts()
    months = [(2025, m) for m in (1, 2, 3)]  # April is partial
    areas, _, _, _ = _area_totals()
    c, q = defaultdict(int), defaultdict(int)
    for r in _crime_rows():
        if r[2] != -1 and _in_period(r[1]) and (r[1].year, r[1].month) in months:
            c[(r[3], (r[1].year, r[1].month))] += r[4]
    for r in _request_rows():
        d = r[4].date()
        if not r[3] and r[1] != 99 and _in_period(d) and (d.year, d.month) in months:
            q[(r[1], (d.year, d.month))] += 1

    def resid(x):
        grand = sum(x[(a, m)] for a in areas for m in months) / (len(areas) * len(months))
        am = {a: sum(x[(a, m)] for m in months) / len(months) for a in areas}
        mm = {m: sum(x[(a, m)] for a in areas) / len(areas) for m in months}
        return [x[(a, m)] - am[a] - mm[m] + grand for a in areas for m in months]

    assert (row["complete_months"], row["areas"]) == (3, 13)
    assert row["area_months"] == 39
    assert row["r"] == half_up(_pearson(resid(c), resid(q)))
    assert row["r"] > 0.5  # the shocks hit both datasets in the same area-months


def test_no_common_period(tmp_path):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["run", "--fixtures", "--db", db, "--no-alerts"]) == 0
    con = duckdb.connect(db, read_only=True)
    try:
        run = nbk.execute(NB, con, {"min_areas": 3})
    finally:
        con.close()
    (cov,) = run["coverage"].as_dicts()
    assert cov["overlap"] is False and cov["days"] == 0 and cov["areas"] == 0
    assert run["areas"].rows == [] and run["correlation"].as_dicts()[0]["spearman"] is None


# --- exports and CLI ------------------------------------------------------------------


def test_committed_notebook_is_up_to_date():
    assert COMMITTED.read_text() == nbk.to_ipynb(NB), (
        "regenerate: lakehouse analysis 311-vs-crime --ipynb "
        "notebooks/311_vs_crime_by_community_area.ipynb")


def test_ipynb_code_gives_the_same_rows(con, run, tmp_path):
    db = tmp_path / "x.duckdb"
    con.execute(f"ATTACH '{db}' AS out")
    con.execute("CREATE SCHEMA out.gold")
    for table in ("agg_daily_crime_by_community_area", "fact_service_requests",
                  "dim_location", "dim_community_area"):
        con.execute(f"CREATE TABLE out.gold.{table} AS SELECT * FROM gold.{table}")
    con.execute("DETACH out")
    source = nbk.to_ipynb(NB).replace(json.dumps("data/lakehouse.duckdb")[1:-1], str(db))
    ns = nbk.run_ipynb_cells(source, {})
    try:
        for name, result in run.results.items():
            assert ns[name].fetchall() == result.rows, name
    finally:
        ns["con"].close()


def test_cli_json(con, tmp_path, capsys):
    db = tmp_path / "cli.duckdb"
    con.execute(f"ATTACH '{db}' AS out")
    con.execute("CREATE SCHEMA out.gold")
    for table in ("agg_daily_crime_by_community_area", "fact_service_requests",
                  "dim_location", "dim_community_area"):
        con.execute(f"CREATE TABLE out.gold.{table} AS SELECT * FROM gold.{table}")
    con.execute("DETACH out")
    assert cli.main(["analysis", "311-vs-crime", "--db", str(db), "--top", "1",
                     "--json"]) == 0
    res = json.loads(capsys.readouterr().out)["results"]
    assert [r["request_type"] for r in res["by_type"]] == ["Graffiti Removal"]
    assert res["correlation"][0]["areas"] == 13
    assert "311-vs-crime" in NOTEBOOKS
