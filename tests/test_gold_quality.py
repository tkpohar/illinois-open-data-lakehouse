import pytest

from lakehouse import cli
from lakehouse.fixtures import load_fixtures
from lakehouse.gold.build import build_all
from lakehouse.quality.expectations import Reconciles, reconciles
from lakehouse.quality.gold_suites import GOLD_SUITES
from lakehouse.quality.suites import SUITES, run_all, run_suite
from lakehouse.reference import load_all
from lakehouse.silver.registry import REGISTRY
from lakehouse.storage.bronze import BronzeStore

FC, FS, FT = "gold.fact_crime_incidents", "gold.fact_service_requests", "gold.fact_taxi_trips"
AC, AS = "gold.agg_daily_crime_by_community_area", "gold.agg_311_sla_by_department"


@pytest.fixture
def lake():
    s = BronzeStore(":memory:")
    load_fixtures(s)
    load_all(s)
    REGISTRY.run(s)
    build_all(s.con)
    yield s
    s.close()


def failed(store, table):
    return [r.name for r in run_suite(store.con, table).failed]


# ------------------------------------------------------------ Reconciles

@pytest.fixture
def con():
    s = BronzeStore(":memory:")
    s.con.execute("CREATE SCHEMA t")
    s.con.execute("CREATE TABLE t.a AS SELECT * FROM range(5) r(x)")
    s.con.execute("CREATE TABLE t.b AS SELECT * FROM range(5) r(x)")
    yield s.con
    s.close()


def test_reconciles_pass_and_fail(con):
    ok = reconciles("t.a", "count(*)", "t.b").run(con)
    assert ok.passed and ok.sample == [(5, 5)] and ok.total_rows == 5
    con.execute("INSERT INTO t.a VALUES (7), (8)")
    bad = reconciles("t.a", "count(*)", "t.b").run(con)
    assert not bad.passed and bad.failing_rows == 2 and bad.status == "fail"
    assert bad.name == "reconciles:count(*)=t.b.count(*)"
    # t.a: 0+1+2+3+4+7+8 = 25; t.b: 0+1+2+3+4 = 10
    assert reconciles("t.a", "sum(x)", "t.b", "sum(x) + 15").run(con).passed


def test_reconciles_tolerance_constant_and_nulls(con):
    con.execute("CREATE TABLE t.f AS SELECT 1.004 AS v")
    assert not reconciles("t.f", "sum(v)", None, "1").run(con).passed
    near = reconciles("t.f", "sum(v)", None, "1", tolerance=0.01).run(con)
    assert near.passed
    off = reconciles("t.f", "sum(v)", None, "1.5", tolerance=0.01).run(con)
    assert not off.passed and off.failing_rows == 1  # sub-unit gaps still count
    con.execute("CREATE TABLE t.empty (v DOUBLE)")
    assert reconciles("t.empty", "sum(v)", None, "0").run(con).passed  # NULL sum is 0
    with pytest.raises(ValueError):
        Reconciles("t.f", tolerance=-1)


def test_reconciles_skips_missing_ref_and_reports_sql_errors(con):
    skipped = reconciles("t.a", "count(*)", "t.nope").run(con)
    assert skipped.skipped and skipped.passed and "t.nope" in skipped.note
    broken = reconciles("t.a", "sum(no_such_column)", "t.b").run(con)
    assert not broken.passed and broken.error


# ------------------------------------------------------------ suites on fixture data

def test_gold_suites_pass_on_fixture_lakehouse(lake):
    suites = run_all(lake.con, list(GOLD_SUITES))
    assert [s.table for s in suites if s.skipped] == []
    for s in suites:
        assert all(r.error is None for r in s.results), [r.error for r in s.results]
        assert s.passed, (s.table, [r.to_dict() for r in s.failed])
        assert not s.skipped_checks, s.table


def test_gold_suites_cover_every_gold_table(lake):
    tables = {r[0] for r in lake.con.execute(
        "SELECT table_schema || '.' || table_name FROM information_schema.tables "
        "WHERE table_schema = 'gold'").fetchall()}
    assert tables == set(GOLD_SUITES)
    for table, exps in GOLD_SUITES.items():
        assert all(e.table == table for e in exps)
        assert len({e.label for e in exps}) == len(exps), f"duplicate labels in {table}"
        assert all(e.severity == "error" for e in exps), table


def test_default_run_is_unchanged_without_gold():
    s = BronzeStore(":memory:")
    assert [x.table for x in run_all(s.con)] == list(SUITES)
    gold = run_all(s.con, list(GOLD_SUITES))
    assert all(x.skipped for x in gold)
    s.close()


# ------------------------------------------------------------ detecting breakage

def test_duplicated_fact_row_breaks_grain_and_reconciliation(lake):
    lake.con.execute(f"INSERT INTO {FC} SELECT * FROM {FC} WHERE crime_id = 13001001")
    assert failed(lake, FC) == ["unique:crime_id", "reconciles:rows=silver.crimes"]
    # the aggregate was built before the duplicate, so it no longer matches the fact
    assert failed(lake, AC) == ["reconciles:crimes=fact"]


def test_lost_fact_row_is_caught(lake):
    lake.con.execute(f"DELETE FROM {FS} WHERE sr_number = 'SR26-00000001'")
    assert failed(lake, FS) == [
        "reconciles:rows=silver.service_requests",
        "reconciles:resolution_hours=silver.service_requests",
    ]
    assert failed(lake, AS) == ["reconciles:requests=fact", "reconciles:resolved=fact",
                                "reconciles:within_sla=fact",
                                "reconciles:resolution_hours=fact"]


def test_orphan_key_and_bad_measure_are_caught(lake):
    lake.con.execute(f"UPDATE {FT} SET pickup_location_key = 990000, trip_total = trip_total "
                     "+ 1 WHERE trip_id = 't-normal'")
    assert failed(lake, FT) == [
        "references:pickup_location_key->gold.dim_location",
        "reconciles:trip_total=silver.taxi_trips",
    ]
    lake.con.execute(f"UPDATE {FC} SET arrest_count = 2 WHERE crime_id = 13001001")
    assert failed(lake, FC) == ["in_range:arrest_count", "reconciles:arrests=silver.crimes"]


def test_dimension_unknown_member_and_uniqueness(lake):
    lake.con.execute("DELETE FROM gold.dim_crime_type WHERE crime_type_key = -1")
    assert failed(lake, "gold.dim_crime_type") == ["unknown_member:crime_type_key=-1"]
    lake.con.execute("INSERT INTO gold.dim_time SELECT * FROM gold.dim_time "
                     "WHERE time_key = 815")
    assert failed(lake, "gold.dim_time") == ["unique:time_key", "rows:one_per_minute"]


def test_aggregate_grain_and_internal_consistency(lake):
    lake.con.execute(f"UPDATE {AC} SET violent_crimes = violent_crimes + 1 "
                     "WHERE date_key = 20251230")
    assert failed(lake, AC) == ["reconciles:categories=crimes"]
    lake.con.execute(f"INSERT INTO {AS} SELECT * FROM {AS} LIMIT 1")
    assert "unique:month_start+owner_department" in failed(lake, AS)


# ------------------------------------------------------------ CLI

def test_cli_dq_gold(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["dq", "--gold", "--db", db]) == 0  # nothing built: all skipped
    assert "gold.fact_crime_incidents: skipped" in capsys.readouterr().out
    for cmd in (["fixtures"], ["silver"], ["gold", "all"]):
        assert cli.main([*cmd, "--db", db]) == 0
    capsys.readouterr()
    assert cli.main(["dq", "--gold", "--db", db]) == 0
    out = capsys.readouterr().out
    assert "gold.fact_crime_incidents: 17/17 expectations passed" in out
    assert "silver.crimes" not in out

    import duckdb

    con = duckdb.connect(db)
    con.execute(f"DELETE FROM {FT} WHERE trip_id = 't-airport'")
    con.close()
    assert cli.main(["dq", "--gold", "--db", db]) == 1
    assert "FAIL reconciles:rows=silver.taxi_trips: 1/4 rows" in capsys.readouterr().out
    # a single gold table can be named like any other suite
    assert cli.main(["dq", FC, "--db", db]) == 0


def test_gold_results_can_be_recorded_and_ci_runs_them(lake, tmp_path):
    from pathlib import Path

    import yaml

    from lakehouse.quality.results import from_suites, record

    rows = from_suites(run_all(lake.con, list(GOLD_SUITES)))
    record(lake.con, rows)
    stored = lake.con.execute(
        "SELECT count(*) FROM quality.results WHERE target LIKE 'gold.%'").fetchone()[0]
    assert stored == len(rows) > 100

    wf = yaml.safe_load((Path(__file__).parents[1] / ".github/workflows/ci.yml").read_text())
    runs = [s.get("run", "") for s in wf["jobs"]["data-quality"]["steps"]]
    assert runs.index("lakehouse gold all --db ci.duckdb") < runs.index(
        "lakehouse dq --gold --db ci.duckdb --record")
