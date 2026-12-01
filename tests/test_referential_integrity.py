import json
from pathlib import Path

import duckdb
import pytest

from lakehouse import cli
from lakehouse.quality import results as qr
from lakehouse.quality.expectations import References, references
from lakehouse.quality.gate import gate_table
from lakehouse.quality.suites import SUITES, run_suite
from lakehouse.reference import load_all
from lakehouse.silver import crimes
from lakehouse.storage.bronze import BronzeStore

FIX = Path(__file__).parent / "fixtures"
CRIMES = json.loads((FIX / "chicago_crimes_sample.json").read_text())
C, CA, PD = "silver.crimes", "reference.community_areas", "reference.police_districts"


@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute("CREATE SCHEMA s")
    c.execute("CREATE TABLE s.ref (k INTEGER)")
    c.executemany("INSERT INTO s.ref VALUES (?)", [(1,), (2,), (3,)])
    c.execute("CREATE TABLE s.fact (id INTEGER, k INTEGER)")
    c.executemany("INSERT INTO s.fact VALUES (?, ?)",
                  [(1, 1), (2, 2), (3, 9), (4, 9), (5, None), (6, 7)])
    yield c
    c.close()


def test_orphans_counted_and_sampled(con):
    r = references("s.fact", "k", "s.ref").run(con)
    assert (r.passed, r.failing_rows, r.total_rows) == (False, 3, 6)
    assert r.sample == [7, 9] and r.name == "references:k->s.ref"
    assert r.status == "fail" and not r.skipped


def test_nulls_are_not_orphans(con):
    con.execute("DELETE FROM s.fact WHERE k IN (7, 9)")
    assert references("s.fact", "k", "s.ref").run(con).passed


def test_null_key_in_reference_does_not_hide_orphans(con):
    con.execute("INSERT INTO s.ref VALUES (NULL)")  # would make a naive NOT IN pass everything
    assert references("s.fact", "k", "s.ref").run(con).failing_rows == 3


def test_different_column_names_and_mostly(con):
    con.execute("CREATE TABLE s.ref2 (key INTEGER)")
    con.execute("INSERT INTO s.ref2 SELECT k FROM s.ref")
    r = references("s.fact", "k", "s.ref2", "key", mostly=0.5).run(con)
    assert r.failing_rows == 3 and r.passed  # 50 % orphans tolerated
    assert not references("s.fact", "k", "s.ref2", "key", mostly=0.6).run(con).passed


def test_missing_reference_table_is_skipped(con):
    r = references("s.fact", "k", "s.missing").run(con)
    assert r.skipped and r.passed and r.status == "skipped"
    assert "lakehouse seed" in r.note and r.to_dict()["skipped"] is True
    assert qr.from_suites([run_suite(con, "s.fact", [references("s.fact", "k", "s.missing")])])[
        0].status == "skipped"


def test_missing_column_is_an_error_not_a_skip(con):
    r = references("s.fact", "nope", "s.ref").run(con)
    assert not r.passed and r.error and not r.skipped


def test_invalid_definition():
    with pytest.raises(ValueError, match="needs column, ref_table and ref_column"):
        References("s.fact", column="k")


# ------------------------------------------------------------------------ suites

def test_suites_declare_integrity_with_policy():
    refs = {(t, e.column): (e.ref_table, e.ref_column, e.severity)
            for t, exps in SUITES.items() for e in exps if e.kind == "references"}
    assert refs == {
        (C, "community_area"): (CA, "community_area", "error"),
        (C, "district"): (PD, "district", "warn"),
        ("silver.service_requests", "community_area"): (CA, "community_area", "error"),
        ("silver.service_requests", "police_district"): (PD, "district", "warn"),
        ("silver.taxi_trips", "pickup_community_area"): (CA, "community_area", "error"),
        ("silver.taxi_trips", "dropoff_community_area"): (CA, "community_area", "error"),
    }


@pytest.fixture
def lake():
    s = BronzeStore(":memory:")
    s.write("chicago_crimes", CRIMES, primary_key="id")
    crimes.build(s)
    yield s
    s.close()


def test_without_seeds_integrity_is_skipped(lake):
    suite = run_suite(lake.con, C)
    assert len(suite.skipped_checks) == 2 and suite.passed and not suite.errors


def test_fixture_crimes_are_consistent_with_reference_data(lake):
    load_all(lake)
    suite = run_suite(lake.con, C)
    assert suite.skipped_checks == [] and suite.passed


def test_retired_district_is_a_warning_unknown_area_an_error(lake):
    load_all(lake)
    lake.con.execute(f"UPDATE {C} SET district = 13 WHERE crime_id = 13001001")  # retired 2012
    suite = run_suite(lake.con, C)
    assert [r.name for r in suite.warnings] == ["references:district->reference.police_districts"]
    assert suite.warnings[0].sample == [13] and suite.errors == []
    gate_table(lake.con, C)  # a warning does not trip the gate

    lake.con.execute(f"UPDATE {C} SET community_area = 0 WHERE crime_id = 13001002")
    suite = run_suite(lake.con, C)
    assert "references:community_area->reference.community_areas" in [r.name for r in
                                                                       suite.errors]


def test_cli_dq_reports_skipped_and_orphans(tmp_path, capsys):
    db = tmp_path / "lh.duckdb"
    s = BronzeStore(db)
    s.write("chicago_crimes", CRIMES, primary_key="id")
    crimes.build(s)
    s.close()
    assert cli.main(["dq", C, "--db", str(db)]) == 0
    assert "silver.crimes: 10/10 expectations passed (2 skipped)" in capsys.readouterr().out

    assert cli.main(["seed", "--db", str(db)]) == 0
    capsys.readouterr()
    con = duckdb.connect(str(db))
    con.execute(f"UPDATE {C} SET district = 21")
    con.close()
    assert cli.main(["dq", C, "--db", str(db)]) == 0  # warn only
    out = capsys.readouterr().out
    assert "silver.crimes: 11/12 expectations passed (1 warning(s))" in out
    assert "WARN references:district->reference.police_districts: 5/5 rows" in out
    assert "e.g. 21" in out
