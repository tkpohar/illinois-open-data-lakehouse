import json

import duckdb
import pytest
import requests

from lakehouse import cli
from lakehouse.config import load_sources
from lakehouse.fixtures import DEFAULT_FIXTURES, FIXTURE_FILES
from lakehouse.orchestration.dag import RetryPolicy
from lakehouse.orchestration.pipeline import (
    PipelineOptions,
    build_pipeline,
    run_pipeline,
)
from lakehouse.storage.bronze import BronzeStore

SOURCES = load_sources()
CRIMES = json.loads((DEFAULT_FIXTURES / FIXTURE_FILES["chicago_crimes"]).read_text())


class FakeClient:
    """Stands in for SocrataClient: serves fixture records, records each call."""

    calls: list = []
    failures: dict = {}  # source -> number of ConnectionErrors to raise first

    def __init__(self, **_):
        self.stats = None

    def fetch(self, source, since=None, max_records=None):
        FakeClient.calls.append((source.name, since, max_records))
        if FakeClient.failures.get(source.name, 0) > 0:
            FakeClient.failures[source.name] -= 1
            raise requests.ConnectionError(f"{source.name} unreachable")
        yield from json.loads((DEFAULT_FIXTURES / FIXTURE_FILES[source.name]).read_text())


@pytest.fixture(autouse=True)
def _reset_fake():
    FakeClient.calls, FakeClient.failures = [], {}


def opts(**kw):
    base = {"sources": SOURCES, "client_factory": FakeClient,
            "ingest_retry": RetryPolicy(max_attempts=3, delay_s=60, backoff=2,
                                        retry_on=(requests.RequestException,))}
    return PipelineOptions(**{**base, **kw})


def statuses(run):
    return {s.name: s.status for s in run.steps}


def test_plan_shape():
    store = BronzeStore(":memory:")
    dag = build_pipeline(store, opts())
    ingest = [f"ingest_{n}" for n in sorted(SOURCES)]
    assert dag.levels() == [ingest, ["silver"], ["gold"], ["gold_checks"]]
    assert "gold" not in build_pipeline(store, opts(gold=False)).steps
    assert "gold_checks" not in build_pipeline(store, opts(gold_checks=False)).steps
    with pytest.raises(ValueError, match="No sources"):
        build_pipeline(store, opts(sources={}))
    store.close()


def test_fixture_run_end_to_end(tmp_path):
    db = tmp_path / "lh.duckdb"
    run = run_pipeline(db, opts(fixtures_dir=DEFAULT_FIXTURES, client_factory=None),
                       run_id="r-fix")
    assert run.ok and set(statuses(run).values()) == {"success"}
    assert run["ingest_chicago_crimes"].result == len(CRIMES)
    assert all(s.passed for s in run["gold_checks"].result)
    con = duckdb.connect(str(db))
    assert con.execute("SELECT DISTINCT run_id FROM bronze.chicago_crimes").fetchall() == [
        ("r-fix",)]
    assert con.execute("SELECT count(*) FROM gold.fact_crime_incidents").fetchone()[0] == 5
    con.close()


def test_api_run_uses_watermarks_unless_full_refresh(tmp_path):
    db = tmp_path / "lh.duckdb"
    assert run_pipeline(db, opts(max_records=50)).ok
    first = dict((name, since) for name, since, _ in FakeClient.calls)
    assert first["chicago_crimes"] is None
    assert {m for _, _, m in FakeClient.calls} == {50}
    FakeClient.calls = []
    assert run_pipeline(db, opts()).ok  # incremental: since = stored watermark
    since = dict((name, s) for name, s, _ in FakeClient.calls)
    assert since["chicago_crimes"] == max(r["updated_on"] for r in CRIMES)
    FakeClient.calls = []
    assert run_pipeline(db, opts(full_refresh=True)).ok
    assert {s for _, s, _ in FakeClient.calls} == {None}


def test_ingest_retries_network_errors(tmp_path):
    FakeClient.failures = {"chicago_taxi_trips": 2}
    waits = []
    run = run_pipeline(tmp_path / "lh.duckdb", opts(), sleep=waits.append)
    assert run.ok
    taxi = run["ingest_chicago_taxi_trips"]
    assert (taxi.status, taxi.attempts) == ("success", 3)
    assert taxi.attempt_errors == ["ConnectionError: chicago_taxi_trips unreachable"] * 2
    assert waits == [60, 120]


def test_failed_source_stops_downstream_but_not_other_sources(tmp_path):
    FakeClient.failures = {"chicago_crimes": 99}
    run = run_pipeline(tmp_path / "lh.duckdb", opts(), sleep=lambda s: None)
    assert not run.ok
    st = statuses(run)
    assert st["ingest_chicago_crimes"] == "failed"
    assert st["ingest_chicago_taxi_trips"] == "success"
    assert (st["silver"], st["gold"], st["gold_checks"]) == ("upstream_failed",) * 3
    assert run["ingest_chicago_crimes"].attempts == 3


def test_silver_failure_fails_the_step(tmp_path, monkeypatch):
    from lakehouse.silver.registry import REGISTRY, Transform

    def boom(store, ctx):
        raise RuntimeError("bad transform")

    t = REGISTRY.transforms["crimes"]
    monkeypatch.setitem(REGISTRY.transforms, "crimes",
                        Transform(t.name, boom, t.depends_on, t.description))
    run = run_pipeline(tmp_path / "lh.duckdb", opts(fixtures_dir=DEFAULT_FIXTURES))
    assert run["silver"].status == "failed"
    assert "crimes (RuntimeError: bad transform)" in run["silver"].error
    assert run["gold"].status == "upstream_failed"


def test_gold_check_errors_fail_the_run(tmp_path, monkeypatch):
    from lakehouse.quality import gold_suites
    from lakehouse.quality.expectations import reconciles

    broken = dict(gold_suites.GOLD_SUITES)
    fc = "gold.fact_crime_incidents"
    broken[fc] = [*broken[fc], reconciles(fc, "count(*)", None, "999", name="impossible")]
    monkeypatch.setattr(gold_suites, "GOLD_SUITES", broken)
    run = run_pipeline(tmp_path / "lh.duckdb", opts(fixtures_dir=DEFAULT_FIXTURES))
    assert run["gold"].status == "success"
    assert run["gold_checks"].status == "failed" and not run.ok
    assert run["gold_checks"].error == (
        "PipelineError: gold checks failed: gold.fact_crime_incidents: impossible")


def test_select_with_upstream(tmp_path):
    run = run_pipeline(tmp_path / "lh.duckdb",
                       opts(fixtures_dir=DEFAULT_FIXTURES,
                            sources={"chicago_crimes": SOURCES["chicago_crimes"]}),
                       select=["gold"], with_upstream=True)
    assert [s.name for s in run.steps] == ["ingest_chicago_crimes", "silver", "gold"]
    assert run.ok


# ------------------------------------------------------------------ CLI

def test_cli_run_fixtures(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["run", "--fixtures", "--db", db, "--run-id", "cli-run"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("run cli-run\n")
    assert "[success] ingest_chicago_crimes" in out and "5 records" in out
    assert "[success] gold_checks" in out and "106/106 checks passed on 12 tables" in out
    assert out.rstrip().splitlines()[-1].startswith("7 success in ")


def test_cli_run_api_with_retry_and_json(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(cli, "SocrataClient", FakeClient)
    FakeClient.failures = {"chicago_crimes": 1}
    db = str(tmp_path / "lh.duckdb")
    rc = cli.main(["run", "--db", db, "--sources", "chicago_crimes", "--retry-delay", "0",
                   "--no-checks", "--json"])
    assert rc == 0
    data = json.loads(capsys.readouterr().out)
    steps = {s["name"]: s for s in data["steps"]}
    assert list(steps) == ["ingest_chicago_crimes", "silver", "gold"]
    assert steps["ingest_chicago_crimes"]["attempts"] == 2 and data["ok"] is True


def test_cli_run_failure_exit_code_and_fail_fast(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(cli, "SocrataClient", FakeClient)
    FakeClient.failures = {"chicago_311_requests": 99}
    db = str(tmp_path / "lh.duckdb")
    rc = cli.main(["run", "--db", db, "--ingest-retries", "1", "--fail-fast"])
    assert rc == 1
    out = capsys.readouterr().out
    assert "[failed] ingest_chicago_311_requests" in out
    assert "[not_run] silver" in out and "(FAILED)" in out


def test_cli_run_plan_and_errors(capsys):
    assert cli.main(["run", "--plan", "--no-gold"]) == 0
    out = capsys.readouterr().out
    assert "2. silver: reference seeds and every silver table" in out
    assert "gold" not in out
    assert cli.main(["run", "--plan", "--select", "gold", "--with-upstream",
                     "--sources", "chicago_crimes", "--fixtures"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "1. ingest_chicago_crimes: bronze.chicago_crimes from fixtures",
        "2. silver: reference seeds and every silver table  (after ingest_chicago_crimes)",
        "3. gold: dimensions, facts and aggregates  (after silver)",
    ]
    assert cli.main(["run", "--sources", "nope"]) == 1
    assert cli.main(["run", "--ingest-retries", "0"]) == 1
    assert cli.main(["run", "--plan", "--select", "nope"]) == 1
