"""Pipeline run history + duration metrics (``ops.pipeline_runs``, ``lakehouse runs``)."""

import json
from datetime import datetime, timedelta, timezone

import duckdb
import pytest
import yaml

from lakehouse import cli
from lakehouse.config import load_sources
from lakehouse.fixtures import DEFAULT_FIXTURES
from lakehouse.orchestration.dag import Dag, DagRun, StepRun
from lakehouse.orchestration.history import (
    record_run,
    run_history,
    run_stats,
    run_steps,
    step_stats,
)
from lakehouse.orchestration.pipeline import PipelineOptions, run_pipeline

T0 = datetime(2026, 12, 1, 6, 0, 0)


def make_run(run_id, day, durations, *, failed=(), pipeline="lakehouse"):
    """A DagRun whose steps took `durations` (step -> seconds), starting on day `day`."""
    start = T0 + timedelta(days=day)
    steps, t = [], start
    for name, secs in durations.items():
        status = "failed" if name in failed else "success"
        steps.append(StepRun(name, status, attempts=1, duration_s=secs, started_at=t,
                             finished_at=t + timedelta(seconds=secs),
                             error="boom" if status == "failed" else None))
        t += timedelta(seconds=secs)
    total = round(sum(durations.values()), 3)
    return DagRun(run_id, steps, total, pipeline=pipeline, started_at=start,
                  finished_at=t)


@pytest.fixture
def con():
    c = duckdb.connect(":memory:")
    yield c
    c.close()


def test_dag_run_carries_pipeline_name_and_timestamps():
    dag = Dag("demo")
    dag.step("a")(lambda ctx: 1)
    before = datetime.now(timezone.utc).replace(tzinfo=None)
    run = dag.run()
    assert run.pipeline == "demo"
    assert before <= run.started_at <= run.finished_at
    assert run.finished_at <= datetime.now(timezone.utc).replace(tzinfo=None)


def test_record_run_stores_the_run_and_its_steps(con):
    run = make_run("r1", 0, {"ingest": 1.0, "silver": 2.0, "gold": 3.0}, failed={"gold"})
    record_run(con, run, trigger="schedule", params={"sources": ["a"]})
    (row,) = run_history(con)
    assert row["run_id"] == "r1" and row["status"] == "failed" and row["pipeline"] == "lakehouse"
    assert (row["steps"], row["succeeded"], row["failed"]) == (3, 2, 1)
    assert row["duration_s"] == 6.0 and row["trigger"] == "schedule"
    assert row["params"] == {"sources": ["a"]}
    assert row["started_at"] == T0
    steps = run_steps(con, "r1")
    assert [(s["step"], s["status"], s["duration_s"]) for s in steps] == [
        ("ingest", "success", 1.0), ("silver", "success", 2.0), ("gold", "failed", 3.0)]
    assert steps[2]["error"] == "boom"
    assert run_steps(con, "nope") == []


def test_recording_the_same_run_id_replaces_it(con):
    record_run(con, make_run("r1", 0, {"a": 1.0}, failed={"a"}))
    record_run(con, make_run("r1", 0, {"a": 1.0, "b": 2.0}))
    (row,) = run_history(con)
    assert row["status"] == "success" and row["steps"] == 2
    assert len(run_steps(con, "r1")) == 2


def test_aware_step_timestamps_are_stored_as_utc(con):
    run = make_run("r1", 0, {"a": 1.0})
    run.steps[0].started_at = datetime(2026, 12, 1, 7, 0, tzinfo=timezone(timedelta(hours=1)))
    record_run(con, run)
    assert run_steps(con, "r1")[0]["started_at"] == datetime(2026, 12, 1, 6, 0)


def test_history_is_newest_first_with_limit_and_filters(con):
    for i in range(5):
        record_run(con, make_run(f"r{i}", i, {"a": 1.0}, failed={"a"} if i % 2 else ()))
    record_run(con, make_run("other", 9, {"a": 1.0}, pipeline="backfill"))
    assert [r["run_id"] for r in run_history(con, 3)] == ["other", "r4", "r3"]
    assert [r["run_id"] for r in run_history(con, status="failed")] == ["r3", "r1"]
    assert [r["run_id"] for r in run_history(con, pipeline="backfill")] == ["other"]


def test_step_stats_over_the_window(con):
    # silver: 1, 2, 3, 4 s then a failure; the failure counts as a run, not as a duration
    for i, secs in enumerate([1.0, 2.0, 3.0, 4.0]):
        record_run(con, make_run(f"r{i}", i, {"ingest": 0.5, "silver": secs}))
    record_run(con, make_run("r4", 4, {"ingest": 0.5, "silver": 0.1}, failed={"silver"}))
    stats = {s["step"]: s for s in step_stats(con)}
    assert list(stats) == ["ingest", "silver"]  # execution order
    silver = stats["silver"]
    assert (silver["runs"], silver["successes"], silver["failures"]) == (5, 4, 1)
    assert silver["success_rate_pct"] == 80.0
    assert (silver["avg_s"], silver["median_s"], silver["max_s"]) == (2.5, 2.5, 4.0)
    assert silver["p95_s"] == pytest.approx(3.85)
    assert silver["last_duration_s"] == 4.0  # latest *successful* duration
    assert silver["last_status"] == "failed"
    assert silver["last_started_at"] == T0 + timedelta(days=4, seconds=0.5)
    # window of the last 2 executions: r3 (4 s, success) and r4 (failed)
    recent = {s["step"]: s for s in step_stats(con, last=2)}["silver"]
    assert (recent["runs"], recent["median_s"], recent["success_rate_pct"]) == (2, 4.0, 50.0)


def test_slow_flag(con):
    for i in range(4):
        record_run(con, make_run(f"r{i}", i, {"gold": 2.0, "quick": 0.1}))
    record_run(con, make_run("r4", 4, {"gold": 9.0, "quick": 0.5}))
    stats = {s["step"]: s for s in step_stats(con)}
    assert stats["gold"]["slow"] is True  # 9 s > 2 x median 2 s
    assert stats["quick"]["slow"] is False  # 5x its median, but under min_slow_s
    assert {s["step"]: s["slow"] for s in step_stats(con, min_slow_s=0.2)}["quick"] is True
    assert not any(s["slow"] for s in step_stats(con, slow_factor=5.0))


def test_a_single_run_is_never_slow(con):
    record_run(con, make_run("r0", 0, {"gold": 50.0}))
    assert step_stats(con)[0]["slow"] is False


def test_skipped_and_blocked_steps_are_not_executions(con):
    run = make_run("r0", 0, {"a": 1.0, "b": 1.0})
    run.steps[1].status = "upstream_failed"
    run.steps[0].status = "failed"
    record_run(con, run)
    stats = {s["step"]: s for s in step_stats(con)}
    assert set(stats) == {"a"}
    assert stats["a"]["median_s"] is None and stats["a"]["success_rate_pct"] == 0.0


def test_run_stats(con):
    assert run_stats(con)["runs"] == 0 and run_stats(con)["success_rate_pct"] is None
    for i, secs in enumerate([1.0, 2.0, 3.0]):
        record_run(con, make_run(f"r{i}", i, {"a": secs}, failed={"a"} if i == 2 else ()))
    s = run_stats(con)
    assert (s["runs"], s["successes"], s["failures"]) == (3, 2, 1)
    assert s["success_rate_pct"] == pytest.approx(66.7)
    assert (s["median_s"], s["max_s"], s["last_status"]) == (2.0, 3.0, "failed")
    assert run_stats(con, last=1)["runs"] == 1
    with pytest.raises(ValueError):
        run_stats(con, last=0)
    with pytest.raises(ValueError):
        step_stats(con, last=0)


# --- run_pipeline and the CLI ---------------------------------------------------------


def _fixture_opts():
    return PipelineOptions(sources=load_sources(), fixtures_dir=DEFAULT_FIXTURES)


def test_run_pipeline_records_every_run(tmp_path):
    db = tmp_path / "lh.duckdb"
    first = run_pipeline(db, _fixture_opts(), run_id="a", trigger="schedule")
    run_pipeline(db, _fixture_opts(), run_id="b", select=["silver"])
    run_pipeline(db, _fixture_opts(), run_id="c", record=False)
    con = duckdb.connect(str(db))
    try:
        rows = run_history(con)
        assert [r["run_id"] for r in rows] == ["b", "a"]
        a = rows[1]
        assert a["status"] == "success" and a["steps"] == 7 and a["trigger"] == "schedule"
        assert a["duration_s"] == first.duration_s
        assert a["params"]["mode"] == "fixtures" and a["params"]["select"] is None
        assert rows[0]["params"]["select"] == ["silver"]
        assert [s["step"] for s in run_steps(con, "a")][-1] == "gold_checks"
    finally:
        con.close()


def test_a_history_error_does_not_fail_the_run(tmp_path, monkeypatch, caplog):
    import lakehouse.orchestration.history as history

    def broken(*a, **k):
        raise duckdb.CatalogException("ops is gone")

    monkeypatch.setattr(history, "record_run", broken)
    run = run_pipeline(tmp_path / "lh.duckdb", _fixture_opts(), select=["silver"])
    assert run.ok
    assert "Could not record pipeline run" in caplog.text


def test_cli_runs_lists_shows_and_reports_stats(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["runs", "--db", db]) == 0
    assert "no runs recorded" in capsys.readouterr().out
    assert cli.main(["run", "--fixtures", "--db", db, "--run-id", "r1"]) == 0
    assert cli.main(["run", "--fixtures", "--db", db, "--run-id", "r2",
                     "--trigger", "manual"]) == 0
    assert cli.main(["run", "--fixtures", "--db", db, "--run-id", "r3", "--no-record"]) == 0
    capsys.readouterr()

    assert cli.main(["runs", "--db", db]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 2
    assert " r2 " in lines[0] and "success" in lines[0] and "7/7 steps ok  manual" in lines[0]
    assert " r1 " in lines[1] and lines[1].endswith("cli")

    assert cli.main(["runs", "--db", db, "--run-id", "r1"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("run r1\n") and "[success] gold_checks (" in out

    assert cli.main(["runs", "--db", db, "--stats"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("last 2 runs: 100.0% succeeded, median ")
    assert any(line.startswith("gold_checks") and "    2  100.0" in line
               for line in out.splitlines())

    assert cli.main(["runs", "--db", db, "--stats", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["runs"]["runs"] == 2 and len(payload["steps"]) == 7

    assert cli.main(["runs", "--db", db, "--failed"]) == 0
    assert "no runs recorded" in capsys.readouterr().out

    assert cli.main(["runs", "--db", db, "--json", "--limit", "1"]) == 0
    (row,) = json.loads(capsys.readouterr().out)
    assert row["run_id"] == "r2"


def test_cli_runs_errors(tmp_path, caplog):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["runs", "--db", db, "--run-id", "missing"]) == 1
    assert "No recorded run 'missing'" in caplog.text
    assert cli.main(["runs", "--db", db, "--last", "0", "--stats"]) == 1


def test_failed_run_is_recorded_with_its_failed_steps(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    empty = tmp_path / "no-fixtures"
    empty.mkdir()
    assert cli.main(["run", "--fixtures", "--fixtures-dir", str(empty), "--db", db,
                     "--run-id", "bad", "--sources", "chicago_crimes"]) == 1
    capsys.readouterr()
    assert cli.main(["runs", "--db", db, "--failed"]) == 0
    out = capsys.readouterr().out
    assert " bad " in out and "failed" in out and "1 failed" in out
    assert "upstream failed" in out


def test_backfill_build_is_recorded_as_a_backfill(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["backfill", "--start", "2025-12-01", "--end", "2026-01-31",
                     "--fixtures", "--db", db, "--build"]) == 0
    capsys.readouterr()
    con = duckdb.connect(db)
    try:
        (row,) = run_history(con)
        assert row["trigger"] == "backfill" and row["steps"] == 3
    finally:
        con.close()


def test_scheduled_workflow_labels_runs_with_the_event():
    from pathlib import Path

    wf = yaml.safe_load((Path(__file__).parents[1] / ".github/workflows/pipeline.yml")
                        .read_text())
    run_step = next(s for s in wf["jobs"]["pipeline"]["steps"]
                    if "--summary" in s.get("run", ""))
    assert '--trigger "${{ github.event_name }}"' in run_step["run"]
