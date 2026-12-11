import json
from datetime import date
from pathlib import Path

import pytest

from lakehouse import cli
from lakehouse.fixtures import load_fixtures
from lakehouse.gold.aggregates import (
    CRIME_CATEGORIES,
    build_311_sla_by_department,
    build_daily_crime_by_community_area,
)
from lakehouse.gold.build import build_all
from lakehouse.gold.facts import SLA_HOURS
from lakehouse.reference import load_all
from lakehouse.silver import crimes, service_requests
from lakehouse.silver.registry import REGISTRY
from lakehouse.silver.typing import MissingInputError
from lakehouse.storage.bronze import BronzeStore

CRIMES = json.loads((Path(__file__).parent / "fixtures" / "chicago_crimes_sample.json"
                     ).read_text())
A = "gold.agg_daily_crime_by_community_area"


@pytest.fixture
def lake():
    s = BronzeStore(":memory:")
    load_fixtures(s)
    load_all(s)
    REGISTRY.run(s)
    yield s
    s.close()


def _extra(lake, *specs):
    """Add crimes copied from the first fixture crime (area 8, theft)."""
    recs = [{**CRIMES[0], "id": str(14000000 + i), "case_number": f"JX{i:06d}",
             "date": when, **changes} for i, (when, changes) in enumerate(specs)]
    lake.write("chicago_crimes", recs, primary_key="id", incremental_column="updated_on")
    crimes.build(lake)


def rows(store, sql):
    cur = store.con.execute(sql)
    cols = [x[0] for x in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def test_fixture_daily_rows(lake):
    built = build_all(lake.con)
    assert built.skipped == {}
    res = built.results["agg_daily_crime_by_community_area"]
    assert (res.table, res.rows, res.source_rows) == (A, 5, 5)
    first = rows(lake, f"SELECT * FROM {A} ORDER BY date_key, community_area_key")[0]
    assert (first["date"], first["community_area"], first["community_area_name"]) == (
        date(2025, 12, 30), 8, "Near North Side")
    assert (first["crimes"], first["property_crimes"], first["arrests"]) == (1, 1, 0)


def test_grain_is_unique_and_counts_reconcile(lake):
    _extra(lake, ("2025-12-30T08:00:00.000", {}),
           ("2025-12-30T09:00:00.000", {"arrest": True, "domestic": True}))
    build_all(lake.con)
    dupes = lake.con.execute(
        f"SELECT count(*) FROM (SELECT date_key, community_area_key FROM {A} "
        "GROUP BY ALL HAVING count(*) > 1)").fetchone()[0]
    assert dupes == 0
    (r,) = rows(lake, f"SELECT * FROM {A} WHERE date_key = 20251230 "
                      "AND community_area_key = 8")
    assert (r["crimes"], r["arrests"], r["domestic_crimes"], r["arrest_rate_pct"]) == (
        3, 1, 1, 33.3)
    totals = lake.con.execute(
        f"SELECT sum(crimes), sum(arrests), sum(domestic_crimes) FROM {A}").fetchone()
    assert totals == lake.con.execute(
        "SELECT count(*), sum(arrest_count), sum(domestic_count) "
        "FROM gold.fact_crime_incidents").fetchone()


def test_category_columns_add_up(lake):
    _extra(lake, ("2026-01-01T12:00:00.000", {"primary_type": "ROBBERY",
                                               "description": "ARMED: HANDGUN"}))
    build_all(lake.con)
    cols = " + ".join(f"{c}_crimes" for c in CRIME_CATEGORIES)
    assert lake.con.execute(f"SELECT count(*) FROM {A} WHERE crimes <> {cols}"
                            ).fetchone()[0] == 0
    got = lake.con.execute(f"SELECT sum(violent_crimes), sum(property_crimes) FROM {A}"
                           ).fetchone()
    assert got == (1, 2)


def test_rolling_seven_day_window(lake):
    _extra(lake, ("2025-12-31T10:00:00.000", {}), ("2026-01-05T10:00:00.000", {}),
           ("2026-01-06T10:00:00.000", {}), ("2026-01-06T11:00:00.000", {}))
    build_all(lake.con)
    got = lake.con.execute(
        f"SELECT date_key, crimes, crimes_7d FROM {A} WHERE community_area_key = 8 "
        "ORDER BY date_key").fetchall()
    # 12-30: 1 | 12-31: 1+1 | 01-05: 1+1+1 | 01-06 (window 12-31..01-06): 1+1+2
    assert got == [(20251230, 1, 1), (20251231, 1, 2), (20260105, 1, 3),
                   (20260106, 2, 4)]


def test_unknown_area_and_date_are_kept(lake):
    _extra(lake, ("2026-01-02T10:00:00.000", {"community_area": None, "district": None}))
    build_all(lake.con)
    lake.con.execute("UPDATE gold.fact_crime_incidents SET date_key = -1 "
                     "WHERE crime_id = 13001002")
    res = build_daily_crime_by_community_area(lake.con)
    assert res.source_rows == 6
    area = lake.con.execute("SELECT community_area_name FROM gold.dim_location "
                            "JOIN gold.fact_crime_incidents USING (location_key) "
                            "WHERE crime_id = 13001002").fetchone()[0]
    unknown = rows(lake, f"SELECT * FROM {A} WHERE community_area_key = -1 OR date_key = -1 "
                         "ORDER BY date_key")
    assert [(r["date_key"], r["community_area_name"], r["crimes"]) for r in unknown] == [
        (-1, area, 1), (20260102, "Unknown", 1)]
    assert unknown[0]["date"] is None and unknown[0]["crimes_7d"] is None
    assert lake.con.execute(f"SELECT sum(crimes) FROM {A}").fetchone()[0] == 6


def test_rebuild_is_idempotent(lake):
    build_all(lake.con)
    first = lake.con.execute(f"SELECT * FROM {A} ORDER BY ALL").fetchall()
    build_daily_crime_by_community_area(lake.con)
    assert lake.con.execute(f"SELECT * FROM {A} ORDER BY ALL").fetchall() == first


def test_missing_inputs_and_skip():
    s = BronzeStore(":memory:")
    with pytest.raises(MissingInputError, match="gold.fact_crime_incidents"):
        build_daily_crime_by_community_area(s.con)
    assert build_all(s.con).skipped["agg_daily_crime_by_community_area"] == \
        "needs fact_crime_incidents"
    s.close()


def test_cli_gold_aggregates(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["gold", "aggregates", "--db", db]) == 1
    assert cli.main(["fixtures", "--db", db]) == 0
    assert cli.main(["silver", "--db", db]) == 0
    assert cli.main(["gold", "all", "--db", db]) == 0
    out = capsys.readouterr().out
    assert "gold.agg_daily_crime_by_community_area: 5 rows from 5 fact rows" in out
    assert cli.main(["gold", "aggregates", "--db", db]) == 0
    assert "agg_daily_crime_by_community_area: 5 rows" in capsys.readouterr().out


# --- 311 SLA by department (Milestone 38) -------------------------------------------

SRS = json.loads((Path(__file__).parent / "fixtures" / "chicago_311_sample.json"
                  ).read_text())
S = "gold.agg_311_sla_by_department"


def _extra_srs(lake, *specs):
    """Add CDOT requests created 2026-02-01 00:00; spec = (hours to close or None, changes)."""
    recs = []
    for i, (hours, changes) in enumerate(specs):
        closed = None if hours is None else f"2026-02-{1 + hours // 24:02d}T{hours % 24:02d}:00:00"
        recs.append({**SRS[0], "sr_number": f"SR26-9{i:07d}",
                     "created_date": "2026-02-01T00:00:00.000", "closed_date": closed,
                     "status": "Open" if hours is None else "Completed", **changes})
    lake.write("chicago_311_requests", recs, primary_key="sr_number")
    service_requests.build(lake)


def test_sla_fixture_rows(lake):
    built = build_all(lake.con)
    res = built.results["agg_311_sla_by_department"]
    assert (res.table, res.rows, res.source_rows) == (S, 2, 4)
    by_dept = {r["owner_department"]: r for r in rows(lake, f"SELECT * FROM {S}")}
    cdot = by_dept["CDOT - DEPARTMENT OF TRANSPORTATION"]
    assert (cdot["month_start"], cdot["year_month"]) == (date(2026, 1, 1), "2026-01")
    assert (cdot["requests"], cdot["completed_requests"], cdot["canceled_requests"],
            cdot["resolved_requests"], cdot["resolved_within_sla"]) == (2, 1, 1, 2, 2)
    assert (cdot["sla_hours"], cdot["sla_pct"], cdot["avg_resolution_hours"]) == (
        SLA_HOURS, 100.0, round((54.5 + 1.67) / 2, 2))
    streets = by_dept["STREETS AND SANITATION"]
    assert (streets["requests"], streets["open_requests"], streets["duplicate_requests"]) \
        == (2, 2, 1)
    # nothing resolved yet: no SLA % or resolution stats rather than a misleading 0
    assert streets["sla_pct"] is None and streets["avg_resolution_hours"] is None


def test_sla_statistics_use_resolved_requests_only(lake):
    _extra_srs(lake, (10, {}), (20, {}), (30, {}), (100, {}), (None, {}))
    build_all(lake.con)
    (feb,) = rows(lake, f"SELECT * FROM {S} WHERE month_start = DATE '2026-02-01'")
    assert (feb["requests"], feb["open_requests"], feb["resolved_requests"],
            feb["resolved_within_sla"]) == (5, 1, 4, 3)
    assert feb["sla_pct"] == 75.0  # 3 of 4 resolved within 72 h; the open one is excluded
    assert (feb["avg_resolution_hours"], feb["median_resolution_hours"],
            feb["p90_resolution_hours"], feb["max_resolution_hours"]) == (40.0, 25.0, 79.0,
                                                                          100.0)
    assert feb["total_resolution_hours"] == 160.0


def test_sla_grain_unique_and_reconciles(lake):
    _extra_srs(lake, (5, {}), (5, {"owner_department": None}),
               (None, {"created_date": None}))
    build_all(lake.con)
    dupes = lake.con.execute(
        f"SELECT count(*) FROM (SELECT month_start, owner_department FROM {S} "
        "GROUP BY ALL HAVING count(*) > 1)").fetchone()[0]
    assert dupes == 0
    totals = lake.con.execute(
        f"SELECT sum(requests), sum(open_requests), sum(resolved_requests), "
        f"sum(resolved_within_sla) FROM {S}").fetchone()
    assert totals == lake.con.execute(
        "SELECT count(*), sum(open_count), sum(resolved_count), "
        "sum(resolved_within_sla_count) FROM gold.fact_service_requests").fetchone()
    got = {(r["year_month"], r["owner_department"]): r["requests"]
           for r in rows(lake, f"SELECT * FROM {S}")}
    assert got[("2026-02", "UNKNOWN")] == 1
    assert got[("Unknown", "CDOT - DEPARTMENT OF TRANSPORTATION")] == 1


def test_sla_months_roll_up_from_additive_columns(lake):
    _extra_srs(lake, (10, {}), (80, {}))
    build_all(lake.con)
    pct = lake.con.execute(
        f"SELECT round(100.0 * sum(resolved_within_sla) / sum(resolved_requests), 1), "
        f"round(sum(total_resolution_hours) / sum(resolved_requests), 2) FROM {S} "
        "WHERE owner_department LIKE 'CDOT%'").fetchone()
    # Jan: 54.5 h and 1.67 h (both within); Feb: 10 h (within) and 80 h (not)
    assert pct == (75.0, round((54.5 + 1.67 + 10 + 80) / 4, 2))


def test_sla_missing_inputs_and_skip():
    s = BronzeStore(":memory:")
    with pytest.raises(MissingInputError, match="gold.fact_service_requests"):
        build_311_sla_by_department(s.con)
    assert build_all(s.con).skipped["agg_311_sla_by_department"] == \
        "needs fact_service_requests"
    s.close()


def test_cli_gold_aggregates_includes_sla(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["fixtures", "--db", db]) == 0
    assert cli.main(["silver", "--db", db]) == 0
    assert cli.main(["gold", "all", "--db", db]) == 0
    assert "gold.agg_311_sla_by_department: 2 rows from 4 fact rows" in \
        capsys.readouterr().out
    assert cli.main(["gold", "aggregates", "--db", db]) == 0
    assert "gold.agg_311_sla_by_department: 2 rows" in capsys.readouterr().out
