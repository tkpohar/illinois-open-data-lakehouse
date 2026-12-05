import duckdb
import pytest

from lakehouse import cli
from lakehouse.fixtures import load_fixtures
from lakehouse.gold.locations import build_locations, location_key_sql
from lakehouse.reference import load_all
from lakehouse.silver.registry import REGISTRY
from lakehouse.silver.typing import MissingInputError
from lakehouse.storage.bronze import BronzeStore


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
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


@pytest.mark.parametrize("area, district, ward, key", [
    (8, 18, 42, 81842),
    (76, None, None, 760000),
    (None, None, None, 0),
    (0, 0, 0, 0),
    (99, 18, 42, 1842),       # invalid area -> unknown part
    (8, 150, 51, 80000),      # invalid district and ward
    (1, 1, 1, 10101),
    (77, 25, 50, 772550),
])
def test_location_key(area, district, ward, key):
    con = duckdb.connect()
    got = con.execute(f"SELECT {location_key_sql('a', 'd', 'w')} "
                      "FROM (SELECT ?::INT AS a, ?::INT AS d, ?::INT AS w)",
                      [area, district, ward]).fetchone()[0]
    assert got == key


def test_location_key_with_missing_columns():
    con = duckdb.connect()
    assert con.execute(f"SELECT {location_key_sql('8', None, None)}").fetchone() == (80000,)


def test_requires_seeds():
    s = BronzeStore(":memory:")
    with pytest.raises(MissingInputError, match="lakehouse seed"):
        build_locations(s.con)
    s.close()


def test_single_geography_dimensions(lake):
    res = build_locations(lake.con)
    assert res.rows["gold.dim_community_area"] == 78
    assert res.rows["gold.dim_police_district"] == 23  # 22 current + unknown
    assert res.rows["gold.dim_ward"] == 51
    assert res.unseeded_districts == []
    assert rows(lake, "SELECT * FROM gold.dim_community_area WHERE community_area_key IN (-1, 8)"
                ) == [{"community_area_key": -1, "community_area": None, "name": "Unknown"},
                      {"community_area_key": 8, "community_area": 8, "name": "Near North Side"}]
    assert lake.con.execute("SELECT name FROM gold.dim_ward WHERE ward_key = 50").fetchone() == (
        "Ward 50",)


def test_dim_location_from_fixtures(lake):
    res = build_locations(lake.con)
    assert res.sources == ["silver.crimes", "silver.service_requests", "silver.taxi_trips"]
    loc = {r["location_key"]: r for r in rows(lake, "SELECT * FROM gold.dim_location")}
    assert loc[0]["community_area_name"] == "Unknown" and loc[0]["community_area_key"] == -1
    assert loc[281227] == {
        "location_key": 281227, "community_area": 28, "community_area_name": "Near West Side",
        "district": 12, "district_name": "Near West", "district_is_current": True,
        "ward": 27, "ward_name": "Ward 27", "community_area_key": 28, "district_key": 12,
        "ward_key": 27}
    assert loc[760000]["community_area_name"] == "O'Hare"  # taxi pickup only
    assert loc[320000]["community_area_name"] == "Loop"    # taxi dropoff only
    assert len(loc) == res.rows["gold.dim_location"]


def test_every_silver_row_joins_dim_location(lake):
    build_locations(lake.con)
    for table, a, d, w in [("silver.crimes", "community_area", "district", "ward"),
                           ("silver.service_requests", "community_area", "police_district",
                            "ward"),
                           ("silver.taxi_trips", "pickup_community_area", None, None),
                           ("silver.taxi_trips", "dropoff_community_area", None, None)]:
        unmatched = lake.con.execute(
            f"SELECT count(*) FROM {table} WHERE {location_key_sql(a, d, w)} NOT IN "
            "(SELECT location_key FROM gold.dim_location)").fetchone()[0]
        assert unmatched == 0, table


def test_retired_district_is_kept_and_flagged(lake):
    lake.con.execute("UPDATE silver.crimes SET district = 13 WHERE crime_id = 13001001")
    res = build_locations(lake.con)
    assert res.unseeded_districts == [13]
    d13 = rows(lake, "SELECT * FROM gold.dim_police_district WHERE district_key = 13")[0]
    assert d13 == {"district_key": 13, "district": 13, "name": "District 13 (not current)",
                   "is_current": False}
    assert rows(lake, "SELECT district_name, district_is_current FROM gold.dim_location "
                "WHERE location_key = 81300") == [{"district_name": "District 13 (not current)",
                                                   "district_is_current": False}]


def test_keys_unique_and_rebuild_idempotent(lake):
    first = build_locations(lake.con)
    before = lake.con.execute("SELECT * FROM gold.dim_location ORDER BY 1").fetchall()
    second = build_locations(lake.con)
    assert first.rows == second.rows
    assert lake.con.execute("SELECT * FROM gold.dim_location ORDER BY 1").fetchall() == before
    for t, k in [("dim_location", "location_key"), ("dim_community_area", "community_area_key"),
                 ("dim_police_district", "district_key"), ("dim_ward", "ward_key")]:
        n, distinct = lake.con.execute(f"SELECT count(*), count(DISTINCT {k}) FROM gold.{t}"
                                       ).fetchone()
        assert n == distinct, t


def test_seeds_only_gives_unknown_location():
    s = BronzeStore(":memory:")
    load_all(s)
    res = build_locations(s.con)
    assert res.sources == [] and res.rows["gold.dim_location"] == 1
    s.close()


def test_cli_gold_locations(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["gold", "locations", "--db", db]) == 1  # no seeds yet
    assert cli.main(["fixtures", "--db", db]) == 0
    assert cli.main(["silver", "--db", db]) == 0
    capsys.readouterr()
    assert cli.main(["gold", "locations", "--db", db]) == 0
    out = capsys.readouterr().out
    assert "gold.dim_community_area: 78 rows" in out and "gold.dim_location:" in out
    assert "from: silver.crimes, silver.service_requests, silver.taxi_trips" in out
