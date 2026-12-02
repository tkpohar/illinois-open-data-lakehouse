"""The CI data-quality job, end to end, in-process (see .github/workflows/ci.yml)."""

import json
import shutil

import pytest
import yaml

from lakehouse import cli
from lakehouse.fixtures import DEFAULT_FIXTURES, FIXTURE_FILES, load_fixtures
from lakehouse.quality import baseline
from lakehouse.quality.suites import run_all
from lakehouse.reference import load_all
from lakehouse.silver.registry import REGISTRY, Context
from lakehouse.storage.bronze import BronzeStore

BASELINE = DEFAULT_FIXTURES / "dq_baseline.json"


@pytest.fixture
def lake():
    store = BronzeStore(":memory:")
    load_fixtures(store)
    load_all(store)
    steps = REGISTRY.run(store, ctx=Context(dq_gate=True))
    assert all(s.status == "ok" for s in steps), [(s.name, s.reason) for s in steps]
    yield store
    store.close()


def test_fixtures_load_every_source():
    store = BronzeStore(":memory:")
    written = load_fixtures(store)
    assert written == {"chicago_crimes": 5, "chicago_311_requests": 4,
                       "chicago_taxi_trips": 4, "illinois_urbana_arrests": 4}
    wm = store.last_watermark("chicago_crimes")
    assert wm == "2026-01-05T18:44:59.000"  # incremental column honoured
    assert store.con.execute(
        "SELECT DISTINCT run_id FROM bronze._ingestion_log").fetchall() == [("fixtures",)]
    store.close()


def test_fixture_errors(tmp_path):
    store = BronzeStore(":memory:")
    with pytest.raises(FileNotFoundError):
        load_fixtures(store, tmp_path)
    with pytest.raises(ValueError, match="unconfigured"):
        load_fixtures(store, sources={})
    store.close()


def test_fixture_lakehouse_matches_committed_baseline(lake):
    suites = run_all(lake.con)
    assert all(not s.skipped for s in suites)
    assert not any(s.errors for s in suites)
    diff = baseline.compare(suites, baseline.load(BASELINE))
    assert diff.clean, (diff.new, diff.resolved)
    assert baseline.load(BASELINE) == {"silver.taxi_trips": {"in_range:fare": "warn"}}


def test_new_finding_is_detected(lake):
    lake.con.execute("UPDATE silver.crimes SET latitude = 0 WHERE crime_id = 13001001")
    diff = baseline.compare(run_all(lake.con), baseline.load(BASELINE))
    assert diff.new == [("silver.crimes", "in_range:latitude", "pass", "warn")]
    assert diff.resolved == []


def test_worsening_and_resolved_findings(lake):
    base = {"silver.taxi_trips": {"in_range:fare": "warn"},
            "silver.crimes": {"unique:crime_id": "fail"}}
    lake.con.execute("UPDATE silver.taxi_trips SET fare = -1")
    diff = baseline.compare(run_all(lake.con), base)
    assert ("silver.crimes", "unique:crime_id", "fail", "pass") in diff.resolved
    assert diff.new == []  # still a warning: 4/4 negative fares is still "warn"

    lake.con.execute("UPDATE silver.crimes SET crime_id = 1")
    diff = baseline.compare(run_all(lake.con), base)
    assert diff.resolved == []  # unique:crime_id fails again, as expected by `base`

    worse = {"silver.taxi_trips": {"in_range:fare": "warn"}}
    lake.con.execute("UPDATE silver.taxi_trips SET pickup_community_area = 500")
    diff = baseline.compare(run_all(lake.con), worse)
    assert ("silver.taxi_trips", "in_range:pickup_community_area", "pass", "fail") in diff.new


def test_baseline_roundtrip_and_validation(tmp_path, lake):
    path = tmp_path / "b.json"
    snap = baseline.save(path, run_all(lake.con))
    assert baseline.load(path) == snap
    path.write_text(json.dumps({"t": {"c": "pass"}}))
    with pytest.raises(ValueError, match="must be warn or fail"):
        baseline.load(path)


def test_ci_workflow_runs_this_pipeline():
    wf = yaml.safe_load((DEFAULT_FIXTURES.parents[1] / ".github/workflows/ci.yml").read_text())
    runs = [s.get("run", "") for s in wf["jobs"]["data-quality"]["steps"]]
    assert "lakehouse fixtures --db ci.duckdb" in runs
    assert "lakehouse silver --db ci.duckdb --dq-gate" in runs
    assert any("--baseline tests/fixtures/dq_baseline.json" in r for r in runs)
    assert set(FIXTURE_FILES.values()) <= {p.name for p in DEFAULT_FIXTURES.iterdir()}


def test_cli_pipeline(tmp_path, capsys):
    db = str(tmp_path / "ci.duckdb")
    assert cli.main(["fixtures", "--db", db]) == 0
    assert "bronze.chicago_crimes: 5 fixture records" in capsys.readouterr().out
    assert cli.main(["silver", "--db", db, "--dq-gate"]) == 0
    assert "7 ok, 0 skipped, 0 failed" in capsys.readouterr().out
    assert cli.main(["dq", "--db", db, "--record", "--baseline", str(BASELINE)]) == 0
    assert "baseline: matches" in capsys.readouterr().out

    # a stale baseline (expects a finding that no longer exists) fails CI
    stale = tmp_path / "stale.json"
    shutil.copy(BASELINE, stale)
    data = json.loads(stale.read_text())
    data["silver.crimes"] = {"unique:crime_id": "fail"}
    stale.write_text(json.dumps(data))
    assert cli.main(["dq", "--db", db, "--baseline", str(stale)]) == 1
    assert "RESOLVED silver.crimes: unique:crime_id (fail -> pass)" in capsys.readouterr().out

    out = tmp_path / "base.json"
    assert cli.main(["dq", "--db", db, "--write-baseline", str(out)]) == 0
    assert json.loads(out.read_text()) == json.loads(BASELINE.read_text())

    assert cli.main(["fixtures", "--db", db, "--dir", str(tmp_path / "none")]) == 1
