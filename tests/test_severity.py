import json
from datetime import date
from pathlib import Path

import duckdb
import pytest

from lakehouse import cli
from lakehouse.config import load_sources
from lakehouse.quality import results as qr
from lakehouse.quality.anomalies import AnomalyResult
from lakehouse.quality.expectations import in_range, not_null
from lakehouse.quality.gate import DataQualityError, gate_table, run_gated
from lakehouse.quality.suites import SUITES, run_suite
from lakehouse.silver import crimes
from lakehouse.silver.registry import REGISTRY, Context
from lakehouse.storage.bronze import BronzeStore

FIX = Path(__file__).parent / "fixtures"
CRIMES = json.loads((FIX / "chicago_crimes_sample.json").read_text())
C = "silver.crimes"


@pytest.fixture
def store():
    s = BronzeStore(":memory:")
    s.write("chicago_crimes", CRIMES, primary_key="id", incremental_column="updated_on")
    crimes.build(s)
    yield s
    s.close()


# --------------------------------------------------------------------- expectations

def test_severity_decides_status(store):
    err = in_range(C, "community_area", 1, 10).run(store.con)
    warn = in_range(C, "community_area", 1, 10, severity="warn").run(store.con)
    ok = in_range(C, "community_area", 1, 77, severity="warn").run(store.con)
    assert (err.passed, err.status) == (False, "fail")
    assert (warn.passed, warn.status) == (False, "warn")
    assert ok.status == "pass"
    assert warn.to_dict()["severity"] == "warn" and warn.to_dict()["status"] == "warn"


def test_invalid_severity():
    with pytest.raises(ValueError, match="severity must be one of"):
        not_null(C, "x", severity="panic")


def test_suite_errors_and_warnings(store):
    s = run_suite(store.con, C, [
        in_range(C, "community_area", 1, 10),
        in_range(C, "community_area", 1, 20, severity="warn"),
        not_null(C, "crime_id"),
    ])
    assert [r.name for r in s.failed] == ["in_range:community_area"] * 2
    assert len(s.errors) == 1 and len(s.warnings) == 1 and not s.passed


def test_repo_suites_severity_policy():
    for table, exps in SUITES.items():
        for e in exps:
            if e.kind in ("unique", "accepted_values") or table.startswith("reference."):
                assert e.severity == "error", e.label
            if e.mostly < 1:
                assert e.severity == "warn", f"{table} {e.label}: tolerant checks warn"


def test_results_map_severity(store):
    s = run_suite(store.con, C, [in_range(C, "community_area", 1, 10, severity="warn")])
    assert [r.status for r in qr.from_suites([s])] == ["warn"]
    a = AnomalyResult("events:x", date(2026, 11, 1), 1, "anomaly", 5, 1, -4, "low")
    assert qr.from_anomalies([a])[0].status == "fail"  # default unchanged
    assert qr.from_anomalies([a], severity="warn")[0].status == "warn"


def test_fixture_taxi_fare_is_now_a_warning():
    s = BronzeStore(":memory:")
    from lakehouse.silver import taxi_trips
    s.write("chicago_taxi_trips", json.loads((FIX / "chicago_taxi_sample.json").read_text()),
            primary_key="trip_id")
    taxi_trips.build(s)
    suite = run_suite(s.con, "silver.taxi_trips")
    assert [r.name for r in suite.warnings] == ["in_range:fare"] and suite.errors == []
    s.close()


# ------------------------------------------------------------------- gated runs

def test_run_gated_collects_everything_without_fail_fast(store):
    sources = load_sources()
    run = run_gated(store, sources)
    assert run.stopped_at is None
    types = {r.check_type for r in run.rows}
    assert types == {"freshness", "expectation", "anomaly"}
    # freshness errors for never-ingested sources, but the run continued
    assert any(r.check_type == "freshness" and r.status == "fail" for r in run.rows)
    assert all(r.status != "fail" for r in run.rows if r.check_type == "anomaly")


def test_fail_fast_stops_at_first_error(store):
    sources = {"chicago_crimes": load_sources()["chicago_crimes"]}
    store.con.execute("UPDATE bronze._ingestion_log SET run_finished = now()::TIMESTAMP")
    store.con.execute("UPDATE bronze._ingestion_log SET watermark = "
                      "strftime(now()::TIMESTAMP, '%Y-%m-%dT%H:%M:%S.000')")
    store.con.execute(f"UPDATE {C} SET ward = 0 WHERE crime_id = 13001003")
    run = run_gated(store, sources, fail_fast=True)
    assert run.stopped_at is not None
    assert (run.stopped_at.target, run.stopped_at.check_name) == (C, "in_range:ward")
    assert run.rows[-1] is run.stopped_at
    assert not any(r.check_type == "anomaly" for r in run.rows)  # never reached
    full = run_gated(store, sources, fail_fast=False)
    assert len(full.rows) > len(run.rows)


def test_fail_fast_ignores_warnings(store):
    sources = {"chicago_crimes": load_sources()["chicago_crimes"]}
    store.con.execute("UPDATE bronze._ingestion_log SET run_finished = now()::TIMESTAMP")
    store.con.execute("UPDATE bronze._ingestion_log SET watermark = "
                      "strftime(now()::TIMESTAMP, '%Y-%m-%dT%H:%M:%S.000')")
    store.con.execute(f"UPDATE {C} SET latitude = 0")  # coordinates are warn-severity
    run = run_gated(store, sources, fail_fast=True)
    assert run.stopped_at is None and run.warnings and not run.errors


# ------------------------------------------------------------------ silver gate

def test_gate_table(store):
    assert gate_table(store.con, C).passed
    assert gate_table(store.con, "silver.unknown") is None
    store.con.execute(f"UPDATE {C} SET community_area = 99")
    with pytest.raises(DataQualityError) as err:
        gate_table(store.con, C)
    assert err.value.table == C and err.value.failures == ["in_range:community_area"]


def test_silver_dq_gate_fails_step_and_skips_dependents():
    s = BronzeStore(":memory:")
    bad = [{**r, "community_area": "99"} for r in CRIMES]
    s.write("chicago_crimes", bad, primary_key="id")
    steps = {x.name: x for x in REGISTRY.run(s, ["crimes"], Context(dq_gate=True))}
    assert steps["crimes"].status == "failed"
    assert "DataQualityError" in steps["crimes"].reason and "in_range:community_area" in \
        steps["crimes"].reason
    assert steps["crimes_geo"].status == "skipped"
    # without the gate the same data builds fine
    steps = {x.name: x for x in REGISTRY.run(s, ["crimes"], Context(full_refresh=True))}
    assert steps["crimes"].status == "ok" and steps["crimes_geo"].status == "ok"
    s.close()


def test_silver_dq_gate_warnings_do_not_fail():
    s = BronzeStore(":memory:")
    s.write("chicago_crimes", [{**r, "latitude": "0"} for r in CRIMES], primary_key="id")
    steps = {x.name: x for x in REGISTRY.run(s, ["crimes"], Context(dq_gate=True))}
    assert steps["crimes"].status == "ok"
    s.close()


# --------------------------------------------------------------------------- CLI

def _db(tmp_path, recs=CRIMES):
    db = tmp_path / "lh.duckdb"
    s = BronzeStore(db)
    s.write("chicago_crimes", recs, primary_key="id", incremental_column="updated_on")
    crimes.build(s)
    s.close()
    return db


def test_cli_dq_fail_on(tmp_path, capsys):
    db = _db(tmp_path)
    con = duckdb.connect(str(db))
    con.execute(f"UPDATE {C} SET latitude = 0")
    con.close()
    assert cli.main(["dq", C, "--db", str(db)]) == 0  # only warnings
    out = capsys.readouterr().out
    assert "(1 warning(s))" in out and "WARN in_range:latitude" in out
    assert cli.main(["dq", C, "--db", str(db), "--fail-on", "warn"]) == 1


def test_cli_anomalies_severity(tmp_path, capsys):
    db = tmp_path / "a.duckdb"
    s = BronzeStore(db)
    for i in range(15):
        recs = [{"id": f"{i}-{k}"} for k in range(500 if i == 14 else 10)]
        s.write("chicago_crimes", recs, primary_key="id", run_id=f"r{i}")
        s.con.execute("UPDATE bronze._ingestion_log SET run_started = ? WHERE run_id = ?",
                      [f"2026-11-{i + 1:02d} 03:41:00", f"r{i}"])
    s.close()
    assert cli.main(["anomalies", "--db", str(db)]) == 1
    assert cli.main(["anomalies", "--db", str(db), "--severity", "warn", "--record"]) == 0
    assert "WARN (high)" in capsys.readouterr().out
    s = BronzeStore(db)
    assert s.con.execute("SELECT DISTINCT status FROM quality.results WHERE "
                         "check_type = 'anomaly' AND status <> 'pass'").fetchall() == [("warn",)]
    s.close()


def test_cli_checks_run_fail_fast(tmp_path, capsys):
    db = _db(tmp_path)
    assert cli.main(["checks", "run", "--db", str(db), "--fail-fast"]) == 1
    out = capsys.readouterr().out
    assert "stopped early (fail-fast) at freshness" in out
    assert out.count("FAIL") == 1  # nothing after the first error


def test_cli_silver_dq_gate(tmp_path, capsys):
    db = tmp_path / "g.duckdb"
    s = BronzeStore(db)
    s.write("chicago_crimes", [{**r, "community_area": "99"} for r in CRIMES], primary_key="id")
    s.close()
    assert cli.main(["silver", "crimes", "--db", str(db), "--dq-gate"]) == 1
    out = capsys.readouterr().out
    assert "[failed] crimes: DataQualityError" in out and "[skipped] crimes_geo" in out
