import json
import re
import shlex
from pathlib import Path

import pytest
import yaml

from lakehouse import cli
from lakehouse.orchestration.dag import DagRun, StepRun
from lakehouse.orchestration.pipeline import markdown_summary

ROOT = Path(__file__).parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "pipeline.yml"


@pytest.fixture(scope="module")
def wf():
    data = yaml.safe_load(WORKFLOW.read_text())
    data["on"] = data.pop(True, data.get("on"))  # YAML 1.1 reads the key `on` as True
    return data


def steps(wf):
    return wf["jobs"]["pipeline"]["steps"]


def lakehouse_commands(wf):
    """Every `lakehouse ...` command in the workflow, with expressions and env vars
    replaced by placeholders, split into argv (without the program name)."""
    out = []
    for step in steps(wf):
        run = step.get("run", "")
        run = re.sub(r"\$\{\{[^}]*\}\}", "X", run)
        run = re.sub(r"\$[A-Z_]+", "", run).replace('""', "X")
        for line in run.replace("\n", " ").split("&&"):
            argv = shlex.split(line)
            if argv and argv[0] == "lakehouse":
                out.append(argv[1:])
    return out


def _cron_ok(expr):
    fields = expr.split()
    limits = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 6)]
    if len(fields) != 5:
        return False
    for field, (lo, hi) in zip(fields, limits, strict=True):
        if field == "*":
            continue
        if not field.isdigit() or not lo <= int(field) <= hi:
            return False
    return True


def test_triggers_permissions_and_concurrency(wf):
    crons = [s["cron"] for s in wf["on"]["schedule"]]
    assert crons and all(_cron_ok(c) for c in crons)
    assert "workflow_dispatch" in wf["on"]
    assert wf["on"]["workflow_dispatch"]["inputs"]["full_refresh"]["type"] == "boolean"
    assert wf["permissions"] == {"contents": "read"}  # never writes to the repo
    assert wf["concurrency"]["cancel-in-progress"] is False
    assert wf["jobs"]["pipeline"]["timeout-minutes"] <= 30


def test_every_lakehouse_command_parses(wf):
    parser = cli.build_parser()
    commands = lakehouse_commands(wf)
    assert len(commands) == 11
    for argv in commands:
        parser.parse_args(argv)  # raises SystemExit on a bad flag


def test_pipeline_step_runs_offline_and_reports(wf):
    (run_args,) = [a for a in lakehouse_commands(wf) if "run" in a and "--plan" not in a]
    args = cli.build_parser().parse_args(run_args)
    assert args.command == "run" and args.fixtures and args.dq_gate and args.log_json
    assert args.json_out == "run.json"
    run_step = next(s for s in steps(wf) if "--summary" in s.get("run", ""))
    assert '--summary "$GITHUB_STEP_SUMMARY"' in run_step["run"]
    assert "github.run_id" in run_step["run"]  # unique run id per workflow run
    later = steps(wf)[steps(wf).index(run_step) + 1:]
    assert all(s.get("if") == "always()" for s in later)  # report even on failure
    upload = next(s for s in later if s.get("uses", "").startswith("actions/upload-artifact"))
    assert set(upload["with"]["path"].split()) == {"run.json", "dq-report.html",
                                                   "crime-trends.md", "311-response.md",
                                                   "taxi-demand.md", "311-vs-crime.md",
                                                   "dashboard.html", "pipeline.duckdb"}


def test_workflow_steps_in_process(tmp_path, capsys):
    """The workflow's commands, run in order against a temp directory."""
    db, summary, out = tmp_path / "p.duckdb", tmp_path / "summary.md", tmp_path / "run.json"
    summary.write_text("earlier step output\n")
    assert cli.main(["run", "--fixtures", "--plan"]) == 0
    assert cli.main(["run", "--fixtures", "--db", str(db), "--dq-gate", "--run-id", "gh-7-1",
                     "--json-out", str(out), "--summary", str(summary)]) == 0
    assert cli.main(["dq", "--gold", "--db", str(db), "--record"]) == 0
    assert cli.main(["checks", "report", "--db", str(db), "--out",
                     str(tmp_path / "r.html")]) == 0
    trends = tmp_path / "crime-trends.md"
    assert cli.main(["analysis", "crime-trends", "--db", str(db), "--min-crimes", "0",
                     "--out", str(trends)]) == 0
    assert trends.read_text().startswith("# Crime trends by community area")
    response = tmp_path / "311-response.md"
    assert cli.main(["analysis", "311-response", "--db", str(db), "--min-requests", "0",
                     "--out", str(response)]) == 0
    assert response.read_text().startswith("# 311 response times by department")
    taxi = tmp_path / "taxi-demand.md"
    assert cli.main(["analysis", "taxi-demand", "--db", str(db), "--min-trips", "0",
                     "--out", str(taxi)]) == 0
    assert taxi.read_text().startswith("# Taxi demand by hour and day of the week")
    versus = tmp_path / "311-vs-crime.md"
    assert cli.main(["analysis", "311-vs-crime", "--db", str(db), "--min-areas", "3",
                     "--out", str(versus)]) == 0
    assert versus.read_text().startswith("# 311 requests and crime by community area")
    dash = tmp_path / "dashboard.html"
    assert cli.main(["dashboard", "--db", str(db), "--out", str(dash)]) == 0
    html = dash.read_text()
    assert html.startswith("<!doctype html>") and "Not available" not in html
    assert "all passing" in html  # the dq step above recorded its checks
    capsys.readouterr()
    data = json.loads(out.read_text())
    assert data["run_id"] == "gh-7-1" and data["ok"] is True and len(data["steps"]) == 7
    text = summary.read_text()
    assert text.startswith("earlier step output\n## Lakehouse pipeline: succeeded")  # appends
    assert "| `gold_checks` | ✅ success | 1 |" in text
    assert "106/106 checks passed on 12 tables" in text


def test_markdown_summary_of_a_failure():
    run = DagRun("r1", [
        StepRun("ingest_x", "failed", attempts=3, duration_s=1.5,
                error="HTTPError: 503 | Service Unavailable\nretry later"),
        StepRun("silver", "upstream_failed", error="upstream failed: ingest_x"),
    ], duration_s=1.5)
    text = markdown_summary(run)
    assert text.startswith("## Lakehouse pipeline: **failed**")
    assert "Run `r1`: 1 failed, 1 upstream_failed in 1.50s." in text
    assert "| `ingest_x` | ❌ failed | 3 | 1.50s | HTTPError: 503 \\| Service Unavailable " \
           "retry later |" in text
    assert "| `silver` | ⛔ upstream_failed | 0 |" in text
