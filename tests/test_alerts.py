"""Alerting hooks: alerts from failed runs and DQ results, sinks, dispatch, CLI."""

import io
import json
from datetime import datetime

import duckdb
import pytest
import requests
import yaml

from lakehouse import cli
from lakehouse.alerts import (
    MAX_ITEMS,
    Alert,
    FileSink,
    GitHubSink,
    LogSink,
    WebhookSink,
    alert_history,
    build_sinks,
    dispatch,
    from_pipeline_run,
    from_suites,
    record_alerts,
)
from lakehouse.orchestration.dag import DagRun, StepRun
from lakehouse.quality.expectations import ExpectationResult
from lakehouse.quality.suites import SuiteResult


def step(name, status="success", error=None):
    return StepRun(name, status, attempts=1, duration_s=0.5, error=error)


def failed_run(*steps, run_id="r1"):
    return DagRun(run_id, list(steps), 1.25, pipeline="lakehouse")


def result(name, table, severity="error", passed=False, failing=3, total=10):
    return ExpectationResult(name=name, table=table, kind="test", columns=("c",),
                             passed=passed, failing_rows=failing, total_rows=total,
                             severity=severity)


class FakeResponse:
    def __init__(self, status=200):
        self.status = status

    def raise_for_status(self):
        if self.status >= 400:
            raise requests.HTTPError(f"{self.status} Server Error")


class FakeSession:
    def __init__(self, status=200, exc=None):
        self.posts, self.status, self.exc = [], status, exc

    def post(self, url, json, timeout):
        self.posts.append((url, json, timeout))
        if self.exc:
            raise self.exc
        return FakeResponse(self.status)


# --- building alerts ------------------------------------------------------------------


def test_successful_run_gives_no_alert():
    assert from_pipeline_run(failed_run(step("a"), step("b", "skipped"))) == []


def test_failed_run_gives_a_pipeline_alert_listing_failed_and_blocked_steps():
    run = failed_run(step("ingest_x", "failed", "ConnectionError: down"),
                     step("ingest_y"), step("silver", "upstream_failed"),
                     step("gold", "not_run"))
    (alert,) = from_pipeline_run(run)
    assert (alert.kind, alert.severity, alert.run_id, alert.source) == (
        "pipeline_failed", "error", "r1", "run")
    assert alert.title == "Pipeline lakehouse failed"
    assert "- ingest_x: ConnectionError: down" in alert.message
    assert "- silver: upstream failed" in alert.message
    assert "- gold: not run" in alert.message
    assert alert.details["failed_steps"] == ["ingest_x"]
    assert alert.details["blocked_steps"] == ["silver", "gold"]


def test_gold_check_failure_also_gives_a_dq_alert():
    run = failed_run(step("gold"), step(
        "gold_checks", "failed", "PipelineError: gold checks failed: gold.fact: unique"))
    kinds = [a.kind for a in from_pipeline_run(run)]
    assert kinds == ["pipeline_failed", "dq_failure"]
    dq = from_pipeline_run(run)[1]
    assert "gold checks failed: gold.fact: unique" in dq.message
    assert dq.details["steps"] == ["gold_checks"]


def test_silver_dq_gate_failure_is_a_dq_alert_but_other_silver_errors_are_not():
    gate = failed_run(step("silver", "failed",
                           "PipelineError: silver transform(s) failed: crimes "
                           "(DataQualityError: silver.crimes failed: not_null:id)"))
    other = failed_run(step("silver", "failed", "PipelineError: crimes (KeyError: x)"))
    assert [a.kind for a in from_pipeline_run(gate)] == ["pipeline_failed", "dq_failure"]
    assert [a.kind for a in from_pipeline_run(other)] == ["pipeline_failed"]


def test_long_lists_are_truncated():
    run = failed_run(*[step(f"s{i}", "failed", "x") for i in range(MAX_ITEMS + 3)])
    (alert,) = from_pipeline_run(run)
    assert f"- s{MAX_ITEMS - 1}: x" in alert.message
    assert f"- s{MAX_ITEMS}: x" not in alert.message
    assert "- ... and 3 more" in alert.message
    assert len(alert.details["failed_steps"]) == MAX_ITEMS + 3  # details keep everything


def test_suite_alerts_errors_and_optionally_warnings():
    suites = [
        SuiteResult("silver.crimes", results=[result("not_null:id", "silver.crimes"),
                                              result("ok", "silver.crimes", passed=True),
                                              result("range", "silver.crimes", "warn")]),
        SuiteResult("silver.taxi", results=[result("unique:id", "silver.taxi")]),
        SuiteResult("silver.none", skipped=True),
    ]
    (err,) = from_suites(suites, run_id="r9")
    assert err.kind == "dq_failure" and err.severity == "error" and err.run_id == "r9"
    assert err.title == "2 data-quality checks failed (error) on 2 tables"
    assert "- silver.crimes: not_null:id (3/10 rows)" in err.message
    assert err.details["tables"] == ["silver.crimes", "silver.taxi"]
    both = from_suites(suites, warnings=True)
    assert [a.kind for a in both] == ["dq_failure", "dq_warning"]
    assert both[1].title == "1 data-quality check failed (warning) on 1 table"
    assert both[1].severity == "warning"


def test_passing_suites_give_no_alert():
    suites = [SuiteResult("t", results=[result("ok", "t", passed=True)])]
    assert from_suites(suites, warnings=True) == []


def test_alert_validation_and_rendering():
    with pytest.raises(ValueError, match="kind"):
        Alert("oops", "error", "t", "m")
    with pytest.raises(ValueError, match="severity"):
        Alert("dq_failure", "fatal", "t", "m")
    a = Alert("dq_failure", "warning", "Title", "body", run_id="r1",
              created_at=datetime(2026, 12, 19, 3, 0))
    assert a.text() == ":warning: *Title* (run `r1`)\nbody"
    d = a.to_dict()
    assert d["created_at"] == "2026-12-19T03:00:00Z" and d["kind"] == "dq_failure"
    assert json.loads(json.dumps(d)) == d


# --- sinks --------------------------------------------------------------------------


ALERT = Alert("pipeline_failed", "error", "Pipeline lakehouse failed", "line 1\nline 2",
              run_id="r1")


def test_log_sink(caplog):
    LogSink().send(ALERT)
    LogSink().send(Alert("dq_warning", "warning", "W", "m"))
    levels = [(r.levelname, r.getMessage()) for r in caplog.records]
    assert ("ERROR", "ALERT pipeline_failed: Pipeline lakehouse failed") in levels
    assert ("WARNING", "ALERT dq_warning: W") in levels


def test_file_sink_appends_json_lines(tmp_path):
    path = tmp_path / "sub" / "alerts.jsonl"
    sink = FileSink(path)
    sink.send(ALERT)
    sink.send(ALERT)
    lines = path.read_text().splitlines()
    assert len(lines) == 2 and json.loads(lines[0])["title"] == "Pipeline lakehouse failed"


def test_webhook_sink_json_and_slack_payloads():
    session = FakeSession()
    WebhookSink("https://hooks.example/x", session=session).send(ALERT)
    WebhookSink("https://hooks.example/y", "slack", timeout=3, session=session).send(ALERT)
    (url1, body1, t1), (url2, body2, t2) = session.posts
    assert url1 == "https://hooks.example/x" and body1["kind"] == "pipeline_failed"
    assert t1 == 10.0 and t2 == 3
    assert body2 == {"text": ":rotating_light: *Pipeline lakehouse failed* (run `r1`)\n"
                             "line 1\nline 2"}


def test_webhook_sink_validates_and_never_shows_the_url():
    with pytest.raises(ValueError, match="must start with http") as exc:
        WebhookSink("ftp://secret-token@host")
    assert "secret-token" not in str(exc.value)
    with pytest.raises(ValueError, match="format"):
        WebhookSink("https://h/x", "teams")
    assert WebhookSink("https://h/secret", session=FakeSession()).name == "webhook:json"


def test_github_sink_escapes_workflow_commands():
    out = io.StringIO()
    GitHubSink(out).send(Alert("dq_failure", "error", "a: b, c", "50% bad\nnext"))
    GitHubSink(out).send(Alert("dq_warning", "warning", "W", "m"))
    assert out.getvalue().splitlines() == [
        "::error title=a%3A b%2C c::50%25 bad%0Anext", "::warning title=W::m"]


# --- dispatch and recording -----------------------------------------------------------


class Broken:
    name = "broken"

    def send(self, alert):
        raise OSError("disk full")


def test_dispatch_keeps_going_when_a_sink_fails(tmp_path, caplog):
    secret = "https://hooks.example/T000/SECRET"
    webhook = WebhookSink(secret, session=FakeSession(exc=requests.ConnectionError(
        f"cannot reach {secret}")))
    file_sink = FileSink(tmp_path / "a.jsonl")
    sent = dispatch([ALERT], [Broken(), webhook, file_sink])
    ((alert, deliveries),) = sent
    assert [(d.sink, d.ok) for d in deliveries] == [
        ("broken", False), ("webhook:json", False), (file_sink.name, True)]
    assert deliveries[0].error == "OSError: disk full"
    assert "SECRET" not in deliveries[1].error and "<webhook>" in deliveries[1].error
    assert "SECRET" not in caplog.text
    assert (tmp_path / "a.jsonl").exists()


def test_http_error_status_is_a_failed_delivery():
    sent = dispatch([ALERT], [WebhookSink("https://h/x", session=FakeSession(500))])
    assert sent[0][1][0].error == "HTTPError: 500 Server Error"


def test_record_and_read_alert_history():
    con = duckdb.connect(":memory:")
    assert record_alerts(con, []) == 0
    sent = dispatch([ALERT, Alert("dq_failure", "error", "DQ", "m",
                                  details={"tables": ["t"]})], [LogSink(), Broken()])
    assert record_alerts(con, sent) == 2
    rows = alert_history(con)
    assert {r["kind"] for r in rows} == {"pipeline_failed", "dq_failure"}
    dq = next(r for r in rows if r["kind"] == "dq_failure")
    assert dq["delivered_to"] == ["log"]
    assert dq["failed_sinks"] == {"broken": "OSError: disk full"}
    assert dq["details"] == {"tables": ["t"]}
    assert len(alert_history(con, limit=1)) == 1


def test_build_sinks_from_options_and_environment(tmp_path):
    names = [s.name for s in build_sinks(env={})]
    assert names == ["log"]
    sinks = build_sinks(webhooks=["https://a/1"], files=[tmp_path / "f"], github=True,
                        env={"LAKEHOUSE_ALERT_WEBHOOK": "https://b/2",
                             "LAKEHOUSE_ALERT_FORMAT": "slack"})
    assert [s.name for s in sinks] == ["log", f"file:{tmp_path / 'f'}", "webhook:slack",
                                       "webhook:slack", "github"]
    assert [s.url for s in sinks if isinstance(s, WebhookSink)] == ["https://a/1",
                                                                    "https://b/2"]
    # an explicit format wins; empty env values (unset GitHub secrets) are ignored
    sinks = build_sinks(webhook_format="json", env={"LAKEHOUSE_ALERT_WEBHOOK": "",
                                                    "LAKEHOUSE_ALERT_FORMAT": "slack"})
    assert [s.name for s in sinks] == ["log"]
    same = build_sinks(webhooks=["https://a/1"], env={"LAKEHOUSE_ALERT_WEBHOOK": "https://a/1"})
    assert len(same) == 2  # not sent twice


# --- CLI ------------------------------------------------------------------------------


@pytest.fixture
def no_env(monkeypatch):
    monkeypatch.delenv("LAKEHOUSE_ALERT_WEBHOOK", raising=False)
    monkeypatch.delenv("LAKEHOUSE_ALERT_FORMAT", raising=False)


def _failing_run(tmp_path, *extra):
    empty = tmp_path / "empty"
    empty.mkdir(exist_ok=True)
    db = str(tmp_path / "lh.duckdb")
    code = cli.main(["run", "--fixtures", "--fixtures-dir", str(empty), "--db", db,
                     "--sources", "chicago_crimes", "--run-id", "bad", *extra])
    return code, db


def test_cli_failed_run_alerts_to_file_github_and_history(tmp_path, capsys, no_env):
    code, db = _failing_run(tmp_path, "--alert-file", str(tmp_path / "a.jsonl"),
                            "--alert-github")
    out = capsys.readouterr().out
    assert code == 1
    assert "::error title=Pipeline lakehouse failed::" in out
    (line,) = (tmp_path / "a.jsonl").read_text().splitlines()
    assert json.loads(line)["run_id"] == "bad"
    con = duckdb.connect(db)
    try:
        (row,) = alert_history(con)
        assert row["kind"] == "pipeline_failed"
        assert row["delivered_to"] == ["log", f"file:{tmp_path / 'a.jsonl'}", "github"]
    finally:
        con.close()


def test_cli_successful_run_sends_nothing(tmp_path, capsys, no_env):
    path = tmp_path / "a.jsonl"
    assert cli.main(["run", "--fixtures", "--db", str(tmp_path / "lh.duckdb"),
                     "--alert-file", str(path), "--alert-github"]) == 0
    assert not path.exists() and "::error" not in capsys.readouterr().out


def test_cli_no_alerts_and_bad_config(tmp_path, capsys, caplog, no_env):
    code, db = _failing_run(tmp_path, "--no-alerts", "--alert-github")
    assert code == 1 and "::error" not in capsys.readouterr().out
    assert "ALERT" not in caplog.text
    con = duckdb.connect(db)
    try:
        assert alert_history(con) == []
    finally:
        con.close()
    assert cli.main(["run", "--fixtures", "--db", db, "--alert-webhook", "nope"]) == 1
    assert "Alert configuration: webhook URL must start with http" in caplog.text


def test_cli_webhook_from_environment(tmp_path, capsys, monkeypatch):
    session = FakeSession()
    monkeypatch.setenv("LAKEHOUSE_ALERT_WEBHOOK", "https://hooks.example/env")
    monkeypatch.setenv("LAKEHOUSE_ALERT_FORMAT", "slack")
    monkeypatch.setattr("lakehouse.alerts.requests.Session", lambda: session)
    code, _ = _failing_run(tmp_path)
    assert code == 1
    ((url, body, _),) = session.posts
    assert url == "https://hooks.example/env"
    assert body["text"].startswith(":rotating_light: *Pipeline lakehouse failed* (run `bad`)")


def test_cli_dq_alerts_on_errors_and_optionally_warnings(tmp_path, capsys, no_env):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["run", "--fixtures", "--db", db, "--no-alerts"]) == 0
    path = tmp_path / "dq.jsonl"
    # the sample data has warning-level findings only
    assert cli.main(["dq", "--db", db, "--alert-file", str(path)]) == 0
    assert not path.exists()
    assert cli.main(["dq", "--db", db, "--alert-file", str(path), "--alert-warnings"]) == 0
    (line,) = path.read_text().splitlines()
    assert json.loads(line)["kind"] == "dq_warning"
    # an error-level failure
    con = duckdb.connect(db)
    con.execute("UPDATE silver.crimes SET crime_id = NULL")
    con.close()
    assert cli.main(["dq", "silver.crimes", "--db", db, "--alert-file", str(path)]) == 1
    last = json.loads(path.read_text().splitlines()[-1])
    assert last["kind"] == "dq_failure" and "silver.crimes" in last["message"]
    capsys.readouterr()


def test_cli_dq_baseline_alerts_only_on_new_findings(tmp_path, capsys, no_env):
    db = str(tmp_path / "lh.duckdb")
    base, path = tmp_path / "base.json", tmp_path / "dq.jsonl"
    assert cli.main(["run", "--fixtures", "--db", db, "--no-alerts"]) == 0
    assert cli.main(["dq", "--db", db, "--write-baseline", str(base),
                     "--alert-file", str(path)]) == 0
    assert cli.main(["dq", "--db", db, "--baseline", str(base),
                     "--alert-file", str(path)]) == 0
    assert not path.exists()
    con = duckdb.connect(db)
    con.execute("UPDATE silver.crimes SET crime_id = NULL")
    con.close()
    assert cli.main(["dq", "--db", db, "--baseline", str(base),
                     "--alert-file", str(path)]) == 1
    (line,) = path.read_text().splitlines()
    alert = json.loads(line)
    assert alert["kind"] == "dq_failure" and "vs the baseline" in alert["title"]
    capsys.readouterr()


def test_scheduled_workflow_sends_annotations_and_optional_webhook():
    from pathlib import Path

    wf = yaml.safe_load((Path(__file__).parents[1] / ".github/workflows/pipeline.yml")
                        .read_text())
    run_step = next(s for s in wf["jobs"]["pipeline"]["steps"]
                    if "--summary" in s.get("run", ""))
    assert "--alert-github" in run_step["run"]
    assert run_step["env"]["LAKEHOUSE_ALERT_WEBHOOK"] == "${{ secrets.LAKEHOUSE_ALERT_WEBHOOK }}"
