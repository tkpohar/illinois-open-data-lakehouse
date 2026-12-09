import json
from datetime import date
from pathlib import Path

import pytest

from lakehouse import cli
from lakehouse.fixtures import load_fixtures
from lakehouse.gold.build import build_all
from lakehouse.gold.dates import build_dim_date
from lakehouse.gold.facts import TAXI_DIMENSIONS, build_fact_taxi_trips
from lakehouse.reference import load_all
from lakehouse.silver import taxi_trips
from lakehouse.silver.registry import REGISTRY
from lakehouse.silver.typing import MissingInputError
from lakehouse.storage.bronze import BronzeStore

TRIPS = json.loads((Path(__file__).parent / "fixtures" / "chicago_taxi_sample.json"
                    ).read_text())
F = "gold.fact_taxi_trips"


@pytest.fixture
def lake():
    s = BronzeStore(":memory:")
    load_fixtures(s)
    load_all(s)
    REGISTRY.run(s)
    yield s
    s.close()


def rows(store, sql):
    cur = store.con.execute(sql)
    cols = [x[0] for x in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def test_build_all_includes_taxi_fact(lake):
    built = build_all(lake.con)
    assert built.skipped == {}
    res = built.results["fact_taxi_trips"]
    assert res.table == F and res.rows == 4
    assert not any(res.remapped.values())
    # two fixture trips have no community areas: both location roles are unknown
    assert res.unknown == {"pickup_date_key": 0, "pickup_time_key": 0,
                           "dropoff_date_key": 0, "dropoff_time_key": 0,
                           "pickup_location_key": 2, "dropoff_location_key": 2}


def test_keys_and_measures_per_trip(lake):
    build_all(lake.con)
    by_id = {r["trip_id"]: r for r in rows(lake, f"SELECT * FROM {F}")}
    airport = by_id["t-airport"]
    assert (airport["pickup_date_key"], airport["pickup_time_key"],
            airport["dropoff_date_key"], airport["dropoff_time_key"]) == (
        20230601, 1730, 20230601, 1815)
    assert (airport["pickup_location_key"], airport["dropoff_location_key"]) == (
        760000, 80000)
    assert (airport["trip_count"], airport["clean_trip_count"], airport["outlier_count"],
            airport["tipped_count"]) == (1, 1, 0, 0)
    normal = by_id["t-normal"]
    assert (normal["pickup_location_key"], normal["dropoff_location_key"]) == (80000, 320000)
    assert normal["tipped_count"] == 1 and normal["trip_total"] == 16.25
    teleport = by_id["t-teleport"]
    assert teleport["outlier_count"] == 1 and teleport["clean_trip_count"] == 0
    assert teleport["outlier_reasons"] == ["implausible_speed", "total_mismatch"]
    assert by_id["t-negative"]["pickup_location_key"] == 0


def test_role_playing_star_join_and_rollups(lake):
    build_all(lake.con)
    star = rows(lake, f"""
        SELECT f.trip_id, d.day_name, t.period_of_day,
               p.community_area_name AS pickup_area, x.community_area_name AS dropoff_area
        FROM {F} f
        JOIN gold.dim_date d ON d.date_key = f.pickup_date_key
        JOIN gold.dim_time t ON t.time_key = f.pickup_time_key
        JOIN gold.dim_date e ON e.date_key = f.dropoff_date_key
        JOIN gold.dim_location p ON p.location_key = f.pickup_location_key
        JOIN gold.dim_location x ON x.location_key = f.dropoff_location_key
        ORDER BY f.trip_id""")
    assert len(star) == 4  # inner joins keep every trip
    airport = star[0]
    assert airport["trip_id"] == "t-airport" and airport["day_name"] == "Thursday"
    assert (airport["pickup_area"], airport["dropoff_area"]) == ("O'Hare", "Near North Side")
    totals = lake.con.execute(f"""
        SELECT sum(trip_count), sum(outlier_count), sum(clean_trip_count),
               sum(tipped_count), sum(trip_total)
        FROM {F}""").fetchone()
    assert totals == (4, 2, 2, 1, 133.75)
    clean = lake.con.execute(f"""
        SELECT sum(trip_total), round(sum(trip_miles), 2),
               round(sum(trip_miles) / (sum(trip_seconds) / 3600.0), 2)
        FROM {F} WHERE NOT is_outlier""").fetchone()
    assert clean == (66.75, 21.4, round(21.4 / ((2640 + 900) / 3600), 2))


def test_same_area_count(lake):
    lake.con.execute("UPDATE silver.taxi_trips SET dropoff_community_area = 8 "
                     "WHERE trip_id = 't-normal'")
    build_all(lake.con)
    got = dict(lake.con.execute(f"SELECT trip_id, same_area_count FROM {F}").fetchall())
    assert got == {"t-normal": 1, "t-airport": 0, "t-negative": 0, "t-teleport": 0}


def test_keys_outside_dimensions_go_to_unknown(lake):
    build_all(lake.con)
    lake.con.execute("UPDATE silver.taxi_trips SET trip_end_at = TIMESTAMP "
                     "'1995-01-01 00:05' WHERE trip_id = 't-normal'")
    lake.con.execute("UPDATE silver.taxi_trips SET pickup_community_area = 50 "
                     "WHERE trip_id = 't-airport'")
    res = build_fact_taxi_trips(lake.con)  # dims not rebuilt
    assert res.remapped == {"pickup_date_key": 0, "pickup_time_key": 0,
                            "dropoff_date_key": 1, "dropoff_time_key": 0,
                            "pickup_location_key": 1, "dropoff_location_key": 0}
    for key, (dim, dim_key, _) in TAXI_DIMENSIONS.items():
        orphans = lake.con.execute(
            f"SELECT count(*) FROM {F} WHERE {key} NOT IN (SELECT {dim_key} FROM {dim})"
        ).fetchone()[0]
        assert orphans == 0, key


def test_grain_one_row_per_trip(lake):
    lake.write("chicago_taxi_trips", [{**TRIPS[0], "tips": "9.99"}],
               primary_key="trip_id")  # a newer version of an existing trip
    taxi_trips.build(lake)
    silver = lake.con.execute("SELECT count(*) FROM silver.taxi_trips").fetchone()[0]
    build_all(lake.con)
    n, distinct = lake.con.execute(
        f"SELECT count(*), count(DISTINCT trip_id) FROM {F}").fetchone()
    assert n == distinct == silver == 4
    assert lake.con.execute(f"SELECT tips FROM {F} WHERE trip_id = ?",
                            [TRIPS[0]["trip_id"]]).fetchone() == (9.99,)


def test_works_without_geo_cleanup():
    s = BronzeStore(":memory:")
    load_fixtures(s)
    load_all(s)
    taxi_trips.build(s)  # typed silver only, no geo columns
    build_dim_date(s.con, date(2023, 1, 1), date(2023, 12, 31))
    with pytest.raises(MissingInputError, match="gold.dim_time, gold.dim_location"):
        build_fact_taxi_trips(s.con)
    built = build_all(s.con)
    assert "fact_taxi_trips" in built.results
    assert built.results["fact_taxi_trips"].rows == 4
    s.close()


def test_missing_inputs():
    s = BronzeStore(":memory:")
    with pytest.raises(MissingInputError, match="silver.taxi_trips"):
        build_fact_taxi_trips(s.con)
    assert build_all(s.con).skipped["fact_taxi_trips"] == "needs locations"
    s.close()


def test_cli_gold_taxi(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["gold", "taxi", "--db", db]) == 1
    assert cli.main(["fixtures", "--db", db]) == 0
    assert cli.main(["silver", "--db", db]) == 0
    assert cli.main(["gold", "all", "--db", db]) == 0
    out = capsys.readouterr().out
    assert "gold.fact_taxi_trips: 4 rows" in out
    assert "'pickup_location_key': 2, 'dropoff_location_key': 2" in out
    assert cli.main(["gold", "taxi", "--db", db]) == 0
    assert "gold.fact_taxi_trips: 4 rows" in capsys.readouterr().out
