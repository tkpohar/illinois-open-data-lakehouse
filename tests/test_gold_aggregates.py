import json
from datetime import date
from pathlib import Path

import pytest

from lakehouse import cli
from lakehouse.fixtures import load_fixtures
from lakehouse.gold.aggregates import (
    CRIME_CATEGORIES,
    build_daily_crime_by_community_area,
)
from lakehouse.gold.build import build_all
from lakehouse.reference import load_all
from lakehouse.silver import crimes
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
