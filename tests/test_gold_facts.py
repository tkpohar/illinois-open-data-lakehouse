import json
from datetime import date
from pathlib import Path

import pytest

from lakehouse import cli
from lakehouse.fixtures import load_fixtures
from lakehouse.gold.build import build_all
from lakehouse.gold.dates import build_dim_date
from lakehouse.gold.facts import CRIME_DIMENSIONS, build_fact_crime_incidents
from lakehouse.reference import load_all
from lakehouse.silver import crimes
from lakehouse.silver.registry import REGISTRY
from lakehouse.silver.typing import MissingInputError
from lakehouse.storage.bronze import BronzeStore

CRIMES = json.loads((Path(__file__).parent / "fixtures" / "chicago_crimes_sample.json"
                     ).read_text())
F = "gold.fact_crime_incidents"


@pytest.fixture
def lake():
    s = BronzeStore(":memory:")
    load_fixtures(s)
    load_all(s)
    REGISTRY.run(s)
    yield s
    s.close()


def star(store):
    cur = store.con.execute(f"""
        SELECT f.crime_id, d.date, d.day_name, t.hh_mm, t.period_of_day,
               l.community_area_name, l.district_name, c.primary_type, c.category,
               f.incident_count, f.arrest_count, f.domestic_count
        FROM {F} f
        JOIN gold.dim_date d USING (date_key) JOIN gold.dim_time t USING (time_key)
        JOIN gold.dim_location l USING (location_key)
        JOIN gold.dim_crime_type c USING (crime_type_key)
        ORDER BY f.crime_id""")
    cols = [x[0] for x in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def test_build_all_and_star_join(lake):
    built = build_all(lake.con)
    assert built.skipped == {}
    res = built.results["fact_crime_incidents"]
    assert res.rows == 5 and not any(res.remapped.values()) and not any(res.unknown.values())
    rows = star(lake)
    assert len(rows) == 5  # every crime survives the inner joins
    first = rows[0]
    assert first["crime_id"] == 13001001 and first["date"] == date(2025, 12, 30)
    assert (first["day_name"], first["hh_mm"], first["period_of_day"]) == (
        "Tuesday", "22:15", "late evening")
    assert (first["community_area_name"], first["district_name"]) == ("Near North Side",
                                                                        "Near North")
    assert (first["primary_type"], first["category"]) == ("THEFT", "property")
    assert sum(r["arrest_count"] for r in rows) == 1  # one arrest in the fixture
    assert sum(r["domestic_count"] for r in rows) == 1
    assert sum(r["incident_count"] for r in rows) == 5


def test_grain_one_row_per_crime(lake):
    lake.write("chicago_crimes", [{**CRIMES[0], "arrest": True,
                                   "updated_on": "2027-01-01T00:00:00.000"}],
               primary_key="id", incremental_column="updated_on")
    crimes.build(lake)
    build_all(lake.con)
    n, distinct, silver = lake.con.execute(
        f"SELECT count(*), count(DISTINCT crime_id), (SELECT count(*) FROM silver.crimes) "
        f"FROM {F}").fetchone()
    assert n == distinct == silver == 5
    assert lake.con.execute(f"SELECT arrest FROM {F} WHERE crime_id = 13001001"
                            ).fetchone() == (True,)  # latest version wins


def test_keys_outside_dimensions_go_to_unknown(lake):
    build_all(lake.con)
    lake.con.execute("UPDATE silver.crimes SET occurred_at = TIMESTAMP '1999-05-01 10:00' "
                     "WHERE crime_id = 13001001")
    lake.con.execute("UPDATE silver.crimes SET occurred_at = NULL WHERE crime_id = 13001002")
    lake.con.execute("UPDATE silver.crimes SET community_area = 55 WHERE crime_id = 13001003")
    res = build_fact_crime_incidents(lake.con)  # dims not rebuilt: area 55 combo unknown
    assert res.remapped == {"date_key": 1, "time_key": 0, "location_key": 1,
                            "crime_type_key": 0}
    assert res.unknown["date_key"] == 2 and res.unknown["time_key"] == 1
    assert res.unknown["location_key"] == 1
    assert len(star(lake)) == 5


def test_every_fact_key_exists_in_its_dimension(lake):
    build_all(lake.con)
    for key, (dim, dim_key, _) in CRIME_DIMENSIONS.items():
        orphans = lake.con.execute(
            f"SELECT count(*) FROM {F} WHERE {key} NOT IN (SELECT {dim_key} FROM {dim})"
        ).fetchone()[0]
        assert orphans == 0, key


def test_missing_inputs():
    s = BronzeStore(":memory:")
    with pytest.raises(MissingInputError, match="silver.crimes"):
        build_fact_crime_incidents(s.con)
    s.write("chicago_crimes", CRIMES, primary_key="id")
    crimes.build(s)
    build_dim_date(s.con, date(2025, 1, 1), date(2026, 12, 31))
    with pytest.raises(MissingInputError, match="gold.dim_time"):
        build_fact_crime_incidents(s.con)
    s.close()


def test_build_all_skips_without_inputs():
    s = BronzeStore(":memory:")
    built = build_all(s.con)
    assert "dates" in built.results
    assert "lakehouse seed" in built.skipped["locations"]
    assert "silver.crimes" in built.skipped["crime_types"]
    assert built.skipped["fact_crime_incidents"] == "needs locations, crime_types"
    s.close()


def test_rebuild_is_idempotent(lake):
    build_all(lake.con)
    first = lake.con.execute(f"SELECT * FROM {F} ORDER BY crime_id").fetchall()
    build_all(lake.con)
    assert lake.con.execute(f"SELECT * FROM {F} ORDER BY crime_id").fetchall() == first


def test_cli_gold_all_and_crimes(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["gold", "crimes", "--db", db]) == 1
    assert cli.main(["gold", "all", "--db", db]) == 0  # skips, not failures
    assert "[skipped] fact_crime_incidents: needs locations, crime_types" in \
        capsys.readouterr().out
    assert cli.main(["fixtures", "--db", db]) == 0
    assert cli.main(["silver", "--db", db]) == 0
    capsys.readouterr()
    assert cli.main(["gold", "all", "--db", db]) == 0
    out = capsys.readouterr().out
    assert "gold.fact_crime_incidents: 5 rows" in out and "skipped" not in out
    assert cli.main(["gold", "crimes", "--db", db]) == 0
