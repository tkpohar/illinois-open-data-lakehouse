"""The crime-trends notebook: results checked against a pure-Python reference on a
synthetic aggregate with known trends, plus the fixture pipeline and the exports."""

import json
import math
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pytest

from lakehouse import cli
from lakehouse.analysis import NOTEBOOKS, crime_trends
from lakehouse.analysis import notebook as nbk

ROOT = Path(__file__).resolve().parents[1]
NB = crime_trends.NOTEBOOK
COMMITTED = ROOT / "notebooks" / "crime_trends_by_community_area.ipynb"

FIRST, LAST = date(2025, 1, 1), date(2025, 6, 15)  # June is a partial month
AREAS = {1: "Rising", 2: "Flat", 3: "Falling", 4: "Tiny", 5: "Spike"}


def _daily(area: int, i: int, day: date) -> int:
    if area == 1:
        return 2 + i // 10          # grows steadily
    if area == 2:
        return 3
    if area == 3:
        return max(0, 18 - i // 10)  # shrinks steadily
    if area == 4:
        return 1 if i % 10 == 0 else 0
    return 30 if day > LAST - timedelta(days=28) else 1  # recent jump only


def _rows():
    rows, i, day = [], 0, FIRST
    while day <= LAST:
        for area, name in AREAS.items():
            n = _daily(area, i, day)
            if n:  # the aggregate is sparse: no row for zero crimes
                rows.append((int(day.strftime("%Y%m%d")), day, area, area, name, n,
                             n // 3, 0, n // 2, n - n // 2, 0, 0, 0))
        if i % 7 == 0:
            rows.append((int(day.strftime("%Y%m%d")), day, -1, None, None, 2, 0, 0, 0, 2,
                         0, 0, 0))
        i += 1
        day += timedelta(days=1)
    rows.append((-1, None, 2, 2, "Flat", 4, 0, 0, 0, 4, 0, 0, 0))
    return rows


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect(":memory:")
    c.execute("CREATE SCHEMA gold")
    c.execute("""CREATE TABLE gold.agg_daily_crime_by_community_area (
        date_key INTEGER, date DATE, community_area_key INTEGER, community_area INTEGER,
        community_area_name VARCHAR, crimes BIGINT, arrests BIGINT, domestic_crimes BIGINT,
        violent_crimes BIGINT, property_crimes BIGINT, other_crimes BIGINT,
        unclassified_crimes BIGINT, index_crimes BIGINT)""")
    c.executemany("INSERT INTO gold.agg_daily_crime_by_community_area VALUES "
                  "(?,?,?,?,?,?,?,?,?,?,?,?,?)", _rows())
    yield c
    c.close()


@pytest.fixture(scope="module")
def run(con):
    return nbk.execute(NB, con)


def _by_area():
    """area -> day -> crimes, known areas and dates only."""
    out = defaultdict(dict)
    for r in _rows():
        if r[2] != -1 and r[0] != -1:
            out[r[3]][r[1]] = r[5]
    return out


def test_coverage(run):
    (row,) = run["coverage"].as_dicts()
    total = sum(r[5] for r in _rows())
    unknown_area = sum(r[5] for r in _rows() if r[2] == -1)
    assert row == {"first_day": FIRST, "last_day": LAST, "days_with_crimes": 166,
                   "areas": 5, "crimes": total, "crimes_without_area": unknown_area,
                   "crimes_without_date": 4}


def test_monthly_counts_changes_and_completeness(run):
    rows = run["monthly"].as_dicts()
    assert [r["month"] for r in rows] == [f"2025-0{m}" for m in range(1, 7)]
    totals = defaultdict(int)
    for r in _rows():
        if r[0] != -1:
            totals[r[1].strftime("%Y-%m")] += r[5]
    assert {r["month"]: r["crimes"] for r in rows} == dict(totals)
    assert [r["complete"] for r in rows] == [True] * 5 + [False]
    assert rows[0]["change"] is None and rows[-1]["change"] is None  # partial June
    feb = rows[1]
    assert feb["change"] == totals["2025-02"] - totals["2025-01"]
    assert feb["change_pct"] == round(100 * feb["change"] / totals["2025-01"], 1)


def test_monthly_fills_months_without_crimes():
    c = duckdb.connect(":memory:")
    c.execute("CREATE SCHEMA gold")
    c.execute("CREATE TABLE gold.agg_daily_crime_by_community_area AS SELECT * FROM "
              "(VALUES (20250105, DATE '2025-01-05', 1, 1, 'A', 2, 1, 0, 1, 1, 0, 0, 0), "
              "(20250320, DATE '2025-03-20', 1, 1, 'A', 3, 0, 0, 0, 3, 0, 0, 0)) "
              "t(date_key, date, community_area_key, community_area, community_area_name, "
              "crimes, arrests, domestic_crimes, violent_crimes, property_crimes, "
              "other_crimes, unclassified_crimes, index_crimes)")
    rows = nbk.execute(NB, c)["monthly"].as_dicts()
    assert [(r["month"], r["crimes"], r["complete"]) for r in rows] == [
        ("2025-01", 2, False), ("2025-02", 0, True), ("2025-03", 3, False)]
    assert rows[1]["violent_pct"] is None  # no division by zero


def test_top_areas_rank_and_recomputed_rates(run):
    rows = run["top_areas"].as_dicts()
    window_start = LAST - timedelta(days=28)
    recent = {a: sum(n for d, n in days.items() if d > window_start)
              for a, days in _by_area().items()}
    expected = sorted(recent.items(), key=lambda kv: (-kv[1], kv[0]))
    assert [(r["community_area"], r["crimes"]) for r in rows] == expected
    assert rows[0]["rank"] == 1 and rows[0]["area"] == "Spike"
    assert round(sum(r["share_pct"] for r in rows)) == 100


def test_top_limits_the_ranking(con):
    assert len(nbk.execute(NB, con, {"top": 2})["top_areas"].rows) == 2


def _reference_period_change(window, min_crimes):
    out = {}
    for area, days in _by_area().items():
        cur = sum(n for d, n in days.items() if d > LAST - timedelta(days=window))
        prev = sum(n for d, n in days.items()
                   if LAST - timedelta(days=2 * window) < d <= LAST - timedelta(days=window))
        if cur + prev >= min_crimes and cur + prev > 0:
            out[area] = (cur, prev, (cur - prev) / math.sqrt(cur + prev))
    return out


def test_period_change_matches_the_reference_and_labels_direction(run):
    rows = {r["community_area"]: r for r in run["period_change"].as_dicts()}
    ref = _reference_period_change(28, 20)
    assert set(rows) == set(ref)
    assert 4 not in rows  # too few crimes
    for area, (cur, prev, z) in ref.items():
        r = rows[area]
        assert (r["current_crimes"], r["previous_crimes"], r["change"]) == (cur, prev,
                                                                            cur - prev)
        assert r["z"] == round(z, 2)
        assert r["full_coverage"] is True
    assert rows[1]["direction"] == "rising" and rows[5]["direction"] == "rising"
    assert rows[3]["direction"] == "falling"
    assert rows[2]["direction"] == "no clear change" and rows[2]["change_pct"] == 0
    zs = [r["z"] for r in run["period_change"].as_dicts()]
    assert zs == sorted(zs, reverse=True)


def test_period_change_flags_windows_before_the_data_starts(con):
    rows = nbk.execute(NB, con, {"window_days": 100})["period_change"].as_dicts()
    assert rows and all(r["full_coverage"] is False for r in rows)


def _fit(ys):
    n = len(ys)
    xs = range(n)
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    syy = sum((y - my) ** 2 for y in ys)
    slope = sxy / sxx
    r2 = None if syy == 0 else (sxy * sxy) / (sxx * syy)
    return slope, my, r2


def test_monthly_trend_matches_a_least_squares_reference(run):
    rows = {r["community_area"]: r for r in run["monthly_trend"].as_dicts()}
    complete = [f"2025-0{m}" for m in range(1, 6)]
    for area, days in _by_area().items():
        months = defaultdict(int)
        for d, n in days.items():
            months[d.strftime("%Y-%m")] += n
        ys = [months.get(m, 0) for m in complete]
        if sum(ys) < 20:
            assert area not in rows
            continue
        slope, mean, r2 = _fit(ys)
        r = rows[area]
        assert r["months"] == 5 and r["crimes"] == sum(ys)
        assert r["slope_per_month"] == round(slope, 2)
        assert r["mean_per_month"] == round(mean, 1)
        assert r["slope_pct"] == round(100 * slope / mean, 1)
        assert r["r2"] == (None if r2 is None else round(r2, 2))
    assert rows[1]["slope_per_month"] > 0 > rows[3]["slope_per_month"]
    # constant per day: only month lengths move it
    assert rows[1]["r2"] > 0.9 and abs(rows[2]["slope_pct"]) < 2
    assert list(rows)[0] == 1  # steepest rise first


def test_monthly_trend_needs_enough_complete_months(con):
    assert nbk.execute(NB, con, {"min_months": 6})["monthly_trend"].rows == []


# --- the notebook framework -----------------------------------------------------------


def test_parameters_are_validated():
    assert NB.resolve() == {"window_days": 28, "min_crimes": 20, "top": 10, "min_months": 3}
    for bad in ({"top": 0}, {"window_days": "7; DROP TABLE x"}, {"top": True},
                {"nope": 1}, {"min_months": 1}):
        with pytest.raises(ValueError):
            NB.resolve(bad)
    assert NB.resolve({"min_crimes": 0})["min_crimes"] == 0


def test_cells_are_validated():
    with pytest.raises(ValueError):
        nbk.Cell("python", "x")
    with pytest.raises(ValueError):
        nbk.Cell("sql", "SELECT 1")
    with pytest.raises(ValueError, match="duplicate"):
        nbk.Notebook("x", "X", (nbk.sql("a", "SELECT 1"), nbk.sql("a", "SELECT 2")))


def test_missing_gold_table_is_explained():
    c = duckdb.connect(":memory:")
    with pytest.raises(nbk.MissingTableError, match="lakehouse run"):
        nbk.execute(NB, c)


def test_markdown_report(run):
    report = nbk.to_markdown(run)
    assert report.startswith("# Crime trends by community area\n")
    assert "Parameters: `window_days=28`" in report
    assert "## 3. Busiest areas in the last 28 days" in report
    assert "```sql\nWITH as_of AS" in report
    assert "| rank | community_area | area | crimes |" in report
    assert "```sql" not in nbk.to_markdown(run, show_sql=False)
    short = nbk.to_markdown(run, max_rows=2)
    assert "more rows not shown" in short


def test_format_value():
    assert [nbk.format_value(v) for v in (None, 1.5, 2.0, 12345, 12345.678, "a|b",
                                          date(2025, 1, 2), math.nan, True)] == [
        "", "1.5", "2", "12,345", "12,345.68", "a\\|b", "2025-01-02", "NaN", "True"]


# --- the Jupyter export ---------------------------------------------------------------


def test_committed_notebook_is_up_to_date():
    assert COMMITTED.read_text() == nbk.to_ipynb(NB), (
        "regenerate: lakehouse analysis crime-trends --ipynb "
        "notebooks/crime_trends_by_community_area.ipynb")


def test_ipynb_is_valid_nbformat_4():
    doc = json.loads(nbk.to_ipynb(NB))
    assert (doc["nbformat"], doc["nbformat_minor"]) == (4, 5)
    ids = [c["id"] for c in doc["cells"]]
    assert len(ids) == len(set(ids))
    for cell in doc["cells"]:
        assert cell["cell_type"] in ("markdown", "code")
        assert isinstance(cell["source"], list)
        if cell["cell_type"] == "code":
            assert cell["outputs"] == [] and cell["execution_count"] is None
    sql_cells = [c for c in doc["cells"] if c["cell_type"] == "code"][1:]
    assert len(sql_cells) == sum(1 for c in NB.cells if c.kind == "sql")


def test_ipynb_code_runs_and_gives_the_same_results(con, run, tmp_path):
    db = tmp_path / "trends.duckdb"
    con.execute(f"ATTACH '{db}' AS out")
    con.execute("CREATE SCHEMA out.gold")
    con.execute("CREATE TABLE out.gold.agg_daily_crime_by_community_area AS "
                "SELECT * FROM gold.agg_daily_crime_by_community_area")
    con.execute("DETACH out")
    source = nbk.to_ipynb(NB).replace(json.dumps("data/lakehouse.duckdb")[1:-1], str(db))
    ns = nbk.run_ipynb_cells(source, {})
    try:
        for name, result in run.results.items():
            assert ns[name].fetchall() == result.rows, name
    finally:
        ns["con"].close()


# --- CLI ------------------------------------------------------------------------------


def test_cli_on_the_fixture_pipeline(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["run", "--fixtures", "--db", db, "--no-alerts"]) == 0
    capsys.readouterr()
    assert cli.main(["analysis", "crime-trends", "--db", db, "--min-crimes", "0",
                     "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["params"]["min_crimes"] == 0
    assert payload["results"]["coverage"][0]["crimes"] == 5
    assert len(payload["results"]["top_areas"]) == 5
    out = tmp_path / "reports" / "trends.md"
    assert cli.main(["analysis", "crime-trends", "--db", db, "--out", str(out)]) == 0
    assert out.read_text().startswith("# Crime trends by community area")


def test_cli_errors(tmp_path, caplog):
    assert cli.main(["analysis", "crime-trends", "--db", str(tmp_path / "none.duckdb")]) == 1
    assert "run `lakehouse run` first" in caplog.text
    empty = tmp_path / "empty.duckdb"
    duckdb.connect(str(empty)).close()
    assert cli.main(["analysis", "crime-trends", "--db", str(empty)]) == 1
    assert cli.main(["analysis", "crime-trends", "--db", str(empty), "--top", "0"]) == 2
    assert cli.main(["analysis", "crime-trends", "--check"]) == 2


def test_cli_ipynb_write_and_check(tmp_path, capsys):
    path = tmp_path / "nb" / "trends.ipynb"
    assert cli.main(["analysis", "crime-trends", "--ipynb", str(path), "--check"]) == 1
    assert cli.main(["analysis", "crime-trends", "--ipynb", str(path)]) == 0
    assert cli.main(["analysis", "crime-trends", "--ipynb", str(path), "--check"]) == 0
    assert "up to date" in capsys.readouterr().out
    assert set(NOTEBOOKS) == {"crime-trends"}
