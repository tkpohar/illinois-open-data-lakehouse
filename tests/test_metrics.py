"""The semantic metrics layer (Milestone 57): definitions, generated SQL, periods and
breakdowns, display rounding, the KPI document generated from it, and its consumers
(CLI and dashboard)."""

import json
import re
import shutil
from datetime import date, datetime

import duckdb
import pytest
import yaml

from lakehouse import cli, dashboard, metrics
from lakehouse.analysis import NOTEBOOKS
from lakehouse.analysis import notebook as nbk

DOC = metrics.DEFAULT_PATH.read_text()


@pytest.fixture(scope="module")
def fixture_db(tmp_path_factory):
    db = tmp_path_factory.mktemp("metrics") / "lakehouse.duckdb"
    assert cli.main(["run", "--fixtures", "--db", str(db), "--no-alerts"]) == 0
    assert cli.main(["dq", "--gold", "--db", str(db), "--record"]) == 0
    return db


@pytest.fixture(scope="module")
def con(fixture_db):
    c = duckdb.connect(str(fixture_db), read_only=True)
    yield c
    c.close()


@pytest.fixture
def scratch(fixture_db, tmp_path):
    db = tmp_path / "copy.duckdb"
    shutil.copy(fixture_db, db)
    c = duckdb.connect(str(db))
    yield c
    c.close()


# --- definitions ------------------------------------------------------------------------


def test_every_metric_is_valid_and_documented():
    assert len(metrics.METRICS) == 18
    entries = re.findall(r"^### `(\w+)` — (.+)$", DOC, re.M)
    assert [e[0] for e in entries] == list(metrics.METRICS), "same KPIs, same order"
    for metric_id, title in entries:
        m = metrics.get(metric_id)
        assert m.title == title
        section = DOC.split(f"### `{metric_id}`", 1)[1].split("\n### ", 1)[0]
        fields = dict(re.findall(r"^\| ([A-Z][\w ]+?) \| (.+) \|$", section, re.M))
        assert fields["Unit"] == m.unit
        assert fields["Good direction"] == m.direction
        assert fields["Source"] == f"`{m.source}`"


def test_bad_definitions_are_refused():
    good = dict(id="x", title="X", domain="D", unit="count", direction="up",
                source="gold.t", base="SELECT 1 FROM gold.t", value="count(*)",
                dimensions=())
    metrics.Metric(**good)
    for change in ({"id": "Bad-Id"}, {"unit": "parsecs"}, {"direction": "sideways"},
                   {"source": "gold.other"}):
        with pytest.raises(ValueError):
            metrics.Metric(**{**good, **change})
    with pytest.raises(KeyError, match="unknown metric 'nope'"):
        metrics.get("nope")


def test_sql_refuses_unknown_dimensions_and_bad_periods():
    with pytest.raises(ValueError, match="cannot be broken down by colour"):
        metrics.get("crimes").sql(["colour"])
    with pytest.raises(ValueError, match="not measured over a date range"):
        metrics.get("pipeline_success_rate_pct").sql(start=date(2026, 1, 1))
    with pytest.raises(ValueError, match="starts after it ends"):
        metrics.get("crimes").sql(start=date(2026, 2, 1), end=date(2026, 1, 1))


def test_sql_shape():
    sql = metrics.get("crimes").sql(["community_area", "month", "community_area"],
                                    date(2026, 1, 1), date(2026, 1, 31))
    assert sql.startswith("WITH base AS (\n    SELECT")
    assert "SELECT community_area, month, sum(incident_count) AS value" in sql
    assert "WHERE day >= DATE '2026-01-01' AND day <= DATE '2026-01-31'" in sql
    assert sql.endswith("GROUP BY community_area, month\nORDER BY community_area, month\n")


# --- values on the fixture lakehouse ----------------------------------------------------


@pytest.mark.parametrize("metric_id, dim", [
    (m.id, d) for m in metrics.METRICS.values() for d in m.dimensions])
def test_every_breakdown_runs(con, metric_id, dim):
    rows = metrics.query(con, metric_id, [dim])
    total = metrics.value(con, metric_id)
    assert all(set(r) == {dim, "value"} for r in rows)
    assert len({r[dim] for r in rows}) == len(rows), "one row per member"
    m = metrics.get(metric_id)
    if m.unit == "count" and total is not None:  # counts add up across members
        assert sum(r["value"] or 0 for r in rows) == total
    if m.unit == "%":
        assert all(r["value"] is None or 0 <= r["value"] <= 100 for r in rows)


def test_counts_are_ints_and_rates_floats(con):
    assert isinstance(metrics.value(con, "crimes"), int)
    assert isinstance(metrics.value(con, "sr_open_requests"), int)
    assert isinstance(metrics.value(con, "arrest_rate_pct"), float)


def test_values_match_the_notebooks(con):
    crime = nbk.execute(NOTEBOOKS["crime-trends"], con)["coverage"].as_dicts()[0]
    taxi = nbk.execute(NOTEBOOKS["taxi-demand"], con)["coverage"].as_dicts()[0]
    assert metrics.value(con, "crimes") == crime["crimes"]
    assert metrics.value(con, "taxi_trips") == taxi["trips"]
    by_area = {r["community_area"]: r["value"]
               for r in metrics.query(con, "crimes", ["community_area"])}
    for area in nbk.execute(NOTEBOOKS["crime-trends"], con,
                            {"window_days": 10_000})["top_areas"].as_dicts():
        assert by_area[area["area"]] == area["crimes"]


def test_period_filters_on_the_day_of_each_row(con):
    days = con.execute("SELECT CAST(occurred_at AS DATE) AS d, count(*) "
                       "FROM gold.fact_crime_incidents GROUP BY 1 ORDER BY 1").fetchall()
    first, last = days[0][0], days[-1][0]
    assert metrics.value(con, "crimes", first, first) == days[0][1]
    assert metrics.value(con, "crimes", start=last) == days[-1][1]
    assert metrics.value(con, "crimes", end=first) == days[0][1]
    assert metrics.value(con, "crimes", date(1990, 1, 1), date(1990, 1, 2)) is None
    assert metrics.value(con, "sr_open_requests", date(1990, 1, 1), date(1990, 1, 2)) == 0


def _crime(n, day, area_key=-1):
    at = datetime(2026, day[0], day[1], 9, 0)
    return (n, at, int(at.strftime("%Y%m%d")), area_key)


def test_per_day_metrics_count_quiet_days_and_clip_months(scratch):
    scratch.execute("DELETE FROM gold.fact_crime_incidents")
    for n, at, key, loc in [_crime(1, (2, 1)), _crime(2, (2, 1)), _crime(3, (2, 10)),
                            _crime(4, (3, 5))]:
        scratch.execute("INSERT INTO gold.fact_crime_incidents (crime_id, occurred_at, "
                        "date_key, location_key, crime_type_key, incident_count, "
                        "arrest_count, domestic_count) VALUES (?, ?, ?, ?, -1, 1, 0, 0)",
                        [n, at, key, loc])
    v = lambda **kw: metrics.value(scratch, "crimes_per_day", **kw)  # noqa: E731
    assert v() == pytest.approx(4 / 33)  # 1 Feb to 5 Mar
    assert v(start=date(2026, 2, 5), end=date(2026, 2, 14)) == pytest.approx(1 / 10)
    assert v(start=date(2026, 2, 1)) == pytest.approx(4 / 33)
    monthly = {r["month"]: r["value"] for r in metrics.query(
        scratch, "crimes_per_day", ["month"])}
    assert monthly == pytest.approx({"2026-02": 3 / 28, "2026-03": 1 / 5})
    clipped = {r["month"]: r["value"] for r in metrics.query(
        scratch, "crimes_per_day", ["month"], date(2026, 2, 5), date(2026, 3, 31))}
    assert clipped == pytest.approx({"2026-02": 1 / 24, "2026-03": 1 / 31})
    # by another dimension, every group divides by the same days
    (area,) = metrics.query(scratch, "crimes_per_day", ["community_area"])
    assert area["value"] == pytest.approx(4 / 33)


def test_missing_tables():
    c = duckdb.connect(":memory:")
    try:
        assert not any(metrics.available(c, m) for m in metrics.METRICS)
        assert dashboard.kpi_value(c, "crimes") is None
    finally:
        c.close()


# --- display ----------------------------------------------------------------------------


@pytest.mark.parametrize("metric_id, value, shown", [
    ("crimes", 1234567, "1,234,567"),
    ("crimes", None, "—"),
    ("crimes_per_day", 2.25, "2.3"),          # half away from zero, not to even
    ("arrest_rate_pct", 12.345, "12.3%"),
    ("arrest_rate_pct", 0.05, "0.1%"),
    ("sr_median_resolution_hours", 54.5, "54.5 h"),
    ("taxi_median_fare", 1234.5, "$1,234.50"),
    ("taxi_median_fare", 2.675, "$2.68"),
])
def test_format_value(metric_id, value, shown):
    assert metrics.format_value(metric_id, value) == shown


# --- the KPI document -------------------------------------------------------------------


def test_kpi_document_is_generated_from_the_metrics():
    assert metrics.check(), "docs/kpis.md is stale: run `lakehouse docs kpis`"
    assert metrics.render(DOC) == DOC  # idempotent
    for m in metrics.METRICS.values():
        assert f"```sql\n{m.sql()}```" in DOC


def test_stale_and_broken_documents(tmp_path):
    stale = tmp_path / "kpis.md"
    stale.write_text(DOC.replace("sum(incident_count) AS value", "count(*) AS value", 1))
    assert not metrics.check(stale)
    assert cli.main(["docs", "kpis", "--check", "--out", str(stale)]) == 1
    assert cli.main(["docs", "kpis", "--out", str(stale)]) == 0
    assert metrics.check(stale) and stale.read_text() == DOC
    assert not metrics.check(tmp_path / "missing.md")
    with pytest.raises(ValueError, match="no entry for crimes"):
        metrics.render(re.sub(r"### `crimes` — .*?(?=### `crimes_per_day`)", "", DOC,
                              flags=re.S))
    with pytest.raises(ValueError, match="no '## Index'"):
        metrics.render("# KPIs\n")


def test_ci_checks_the_kpi_document():
    ci = metrics.DEFAULT_PATH.parents[1] / ".github" / "workflows" / "ci.yml"
    runs = [s.get("run", "") for s in yaml.safe_load(ci.read_text())["jobs"]["test"]["steps"]]
    assert "lakehouse docs kpis --check" in runs


# --- consumers --------------------------------------------------------------------------


def test_dashboard_tiles_are_the_metrics(con):
    html, _ = dashboard.build(con)
    for metric_id, title in (("crimes", "Crimes"), ("service_requests", "311 requests"),
                             ("taxi_trips", "Taxi trips")):
        shown = metrics.format_value(metric_id, metrics.value(con, metric_id))
        assert f"{title}</span><b>{shown}</b>" in html
    on_time = metrics.format_value("sr_on_time_pct", metrics.value(con, "sr_on_time_pct"))
    assert f"{on_time} on time" in html


def test_cli_table(fixture_db, capsys):
    assert cli.main(["metrics", "--db", str(fixture_db)]) == 0
    out = capsys.readouterr().out
    for m in metrics.METRICS.values():
        assert re.search(rf"^{re.escape(m.title)} +\S.* {m.id}$", out, re.M), m.id
    crimes = metrics.value(duckdb.connect(str(fixture_db), read_only=True), "crimes")
    assert re.search(rf"^Crimes +{crimes} +crimes$", out, re.M)


def test_cli_breakdown_and_json(fixture_db, capsys):
    db = str(fixture_db)
    assert cli.main(["metrics", "service_requests", "--by", "department", "--db", db]) == 0
    out = capsys.readouterr().out
    assert out.startswith("311 service requests (service_requests)\n")
    assert "STREETS AND SANITATION" in out
    assert cli.main(["metrics", "crimes", "arrest_rate_pct", "--by", "month", "--from",
                     "2025-12-01", "--to", "2025-12-31", "--json", "--db", db]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["period"] == {"from": "2025-12-01", "to": "2025-12-31"}
    assert payload["by"] == ["month"]
    rows = payload["metrics"]["crimes"]["rows"]
    assert [r["month"] for r in rows] == ["2025-12"]
    assert payload["metrics"]["arrest_rate_pct"]["unit"] == "%"


def test_cli_default_selection_follows_the_options(fixture_db, capsys):
    db = str(fixture_db)
    assert cli.main(["metrics", "--by", "department", "--db", db]) == 0
    titles = re.findall(r"^\S.* \((\w+)\)$", capsys.readouterr().out, re.M)
    assert titles and all(t.startswith(("sr_", "service_")) for t in titles)
    assert cli.main(["metrics", "--from", "2026-01-01", "--db", db]) == 0
    out = capsys.readouterr().out
    assert "pipeline_success_rate_pct" not in out and "dq_pass_rate_pct" not in out


def test_cli_sql_and_list_need_no_database(tmp_path, capsys):
    missing = str(tmp_path / "none.duckdb")
    assert cli.main(["metrics", "sr_on_time_pct", "--by", "month", "--sql",
                     "--db", missing]) == 0
    out = capsys.readouterr().out
    assert out.startswith("-- sr_on_time_pct: 311 on-time rate\nWITH base AS (")
    assert metrics.get("sr_on_time_pct").sql(["month"]) in out
    assert cli.main(["metrics", "--list"]) == 0
    out = capsys.readouterr().out
    assert "by: month, department, request_type, community_area" in out
    assert "(last 30 runs)" in out and "(latest results)" in out


@pytest.mark.parametrize("argv, code", [
    (["metrics", "nope"], 2),
    (["metrics", "crimes", "--by", "department"], 2),
    (["metrics", "pipeline_success_rate_pct", "--from", "2026-01-01"], 2),
    (["metrics", "--from", "2026-02-01", "--to", "2026-01-01"], 2),
    (["metrics", "--by", "colour"], 2),
])
def test_cli_errors(fixture_db, argv, code):
    assert cli.main([*argv, "--db", str(fixture_db)]) == code


def test_cli_bad_date_and_missing_database(tmp_path):
    with pytest.raises(SystemExit) as exc:
        cli.main(["metrics", "--from", "January"])
    assert exc.value.code == 2
    assert cli.main(["metrics", "--db", str(tmp_path / "none.duckdb")]) == 1


def test_cli_marks_metrics_whose_tables_are_missing(tmp_path, capsys, caplog):
    empty = tmp_path / "empty.duckdb"
    duckdb.connect(str(empty)).close()
    with caplog.at_level("WARNING"):
        assert cli.main(["metrics", "crimes", "taxi_trips", "--db", str(empty)]) == 0
    assert capsys.readouterr().out.count("not available") == 2
    assert sum("not available" in r.message for r in caplog.records) == 2
