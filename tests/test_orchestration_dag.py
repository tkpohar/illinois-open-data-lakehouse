import io
import json

import pytest

from lakehouse.logging_setup import configure_logging, get_run_id
from lakehouse.orchestration import (
    CycleError,
    Dag,
    DagError,
    RetryPolicy,
    Step,
)
from lakehouse.silver.typing import MissingInputError


class FakeTime:
    """Deterministic clock: ``sleep`` advances it and records each wait."""

    def __init__(self):
        self.now, self.sleeps = 0.0, []

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def flaky(failures, exc=ConnectionError, value="ok"):
    """A step function that raises ``exc`` ``failures`` times, then returns ``value``."""
    calls = {"n": 0}

    def fn(ctx):
        calls["n"] += 1
        if calls["n"] <= failures:
            raise exc(f"attempt {calls['n']}")
        return value

    fn.calls = calls
    return fn


def diamond():
    """ingest -> (silver_a, silver_b) -> gold -> checks, plus an independent export."""
    dag = Dag("test")
    order = []

    def rec(name):
        def fn(ctx):
            order.append(name)
            return name.upper()
        return fn

    dag.add(Step("ingest", rec("ingest")))
    dag.add(Step("silver_b", rec("silver_b"), ("ingest",)))
    dag.add(Step("silver_a", rec("silver_a"), ("ingest",)))
    dag.add(Step("gold", rec("gold"), ("silver_a", "silver_b")))
    dag.add(Step("checks", rec("checks"), ("gold",)))
    dag.add(Step("export", rec("export"), ("ingest",)))
    return dag, order


# ------------------------------------------------------------------ planning

def test_plan_is_dependency_ordered_and_deterministic():
    dag, _ = diamond()
    assert dag.plan() == ["ingest", "export", "silver_a", "silver_b", "gold", "checks"]
    assert dag.levels() == [["ingest"], ["export", "silver_a", "silver_b"], ["gold"],
                            ["checks"]]


def test_selection_with_upstream_and_downstream():
    dag, _ = diamond()
    assert dag.plan(["gold"]) == ["gold"]
    assert dag.plan(["gold"], with_upstream=True) == ["ingest", "silver_a", "silver_b",
                                                      "gold"]
    assert dag.plan(["silver_a"], with_downstream=True) == ["silver_a", "gold", "checks"]
    with pytest.raises(DagError, match="Unknown step"):
        dag.plan(["nope"])


def test_invalid_definitions():
    dag = Dag()
    dag.add(Step("a", lambda c: 1, ("b",)))
    with pytest.raises(DagError, match="unknown step"):
        dag.validate()
    dag.add(Step("b", lambda c: 1, ("a",)))
    with pytest.raises(CycleError, match=r"\['a', 'b'\]"):
        dag.validate()
    with pytest.raises(DagError, match="already defined"):
        dag.add(Step("a", lambda c: 1))
    selfish = Dag()
    selfish.add(Step("x", lambda c: 1, ("x",)))
    with pytest.raises(CycleError, match="itself"):
        selfish.validate()


def test_step_decorator_and_mermaid():
    dag = Dag()

    @dag.step()
    def ingest(ctx):
        """Pull new records."""
        return 3

    @dag.step(depends_on=["ingest"])
    def silver(ctx):
        return ctx.result_of("ingest") * 2

    assert dag.steps["ingest"].description == "Pull new records."
    assert dag.run().steps[1].result == 6
    assert dag.to_mermaid() == (
        'flowchart LR\n    ingest["ingest"]\n    silver["silver"]\n    ingest --> silver')


# ------------------------------------------------------------------ running

def test_run_success_passes_results_and_params():
    dag = Dag()
    dag.add(Step("a", lambda ctx: ctx.params["n"] + 1))
    dag.add(Step("b", lambda ctx: ctx.result_of("a") * 10, ("a",)))
    run = dag.run(params={"n": 1}, run_id="r1")
    assert run.ok and run.run_id == "r1"
    assert [(s.name, s.status, s.attempts, s.result) for s in run.steps] == [
        ("a", "success", 1, 2), ("b", "success", 1, 20)]
    assert run["b"].started_at <= run["b"].finished_at
    assert run.summary() == "2 success"


def test_failure_blocks_downstream_but_not_other_branches():
    dag, order = diamond()

    def boom(ctx):
        raise ValueError("bad data")

    dag.steps["silver_a"] = Step("silver_a", boom, ("ingest",))
    run = dag.run()
    assert not run.ok
    assert {s.name: s.status for s in run.steps} == {
        "ingest": "success", "export": "success", "silver_a": "failed",
        "silver_b": "success", "gold": "upstream_failed", "checks": "upstream_failed"}
    assert run["silver_a"].error == "ValueError: bad data"
    assert run["gold"].error == "upstream failed: silver_a"
    assert run["checks"].error == "upstream failed: gold"
    assert order == ["ingest", "export", "silver_b"]


def test_fail_fast_stops_the_run():
    dag, order = diamond()
    dag.steps["export"] = Step("export", flaky(5), ("ingest",))
    run = dag.run(fail_fast=True)
    assert run.by_status("not_run") == ["silver_a", "silver_b", "gold", "checks"]
    assert run.by_status("failed") == ["export"] and order == ["ingest"]


def test_missing_input_skips_step_and_dependents_without_retry():
    def missing(ctx):
        raise MissingInputError("no bronze data")

    dag, _ = diamond()
    dag.steps["silver_b"] = Step("silver_b", missing, ("ingest",),
                                 RetryPolicy(max_attempts=3))
    run = dag.run()
    assert run.ok  # skips are not failures
    assert run["silver_b"].status == "skipped" and run["silver_b"].attempts == 1
    assert run["gold"].status == "skipped"
    assert run["gold"].error == "upstream skipped: silver_b"
    assert run["export"].status == "success"


# ------------------------------------------------------------------ retries

def test_retry_until_success_with_exponential_backoff():
    t = FakeTime()
    fn = flaky(3)
    dag = Dag()
    dag.add(Step("fetch", fn, retry=RetryPolicy(max_attempts=5, delay_s=2, backoff=3)))
    run = dag.run(sleep=t.sleep, clock=t.clock)
    step = run["fetch"]
    assert (step.status, step.attempts, step.result) == ("success", 4, "ok")
    assert t.sleeps == [2, 6, 18]
    assert step.attempt_errors == ["ConnectionError: attempt 1", "ConnectionError: attempt 2",
                                   "ConnectionError: attempt 3"]
    assert step.error is None and step.duration_s == 26.0


def test_retries_exhausted():
    t = FakeTime()
    dag = Dag()
    dag.add(Step("fetch", flaky(10), retry=RetryPolicy(max_attempts=3, delay_s=1)))
    run = dag.run(sleep=t.sleep, clock=t.clock)
    assert (run["fetch"].status, run["fetch"].attempts) == ("failed", 3)
    assert run["fetch"].error == "ConnectionError: attempt 3"
    assert t.sleeps == [1, 2]  # no wait after the last attempt


def test_only_listed_exceptions_are_retried():
    t = FakeTime()
    dag = Dag()
    policy = RetryPolicy(max_attempts=4, retry_on=(ConnectionError, TimeoutError))
    dag.add(Step("net", flaky(1, TimeoutError), retry=policy))
    dag.add(Step("bug", flaky(1, KeyError), retry=policy))
    run = dag.run(sleep=t.sleep, clock=t.clock)
    assert (run["net"].status, run["net"].attempts) == ("success", 2)
    assert (run["bug"].status, run["bug"].attempts) == ("failed", 1)


def test_retry_policy_delays_and_validation():
    p = RetryPolicy(max_attempts=10, delay_s=10, backoff=2, max_delay_s=60)
    assert [p.delay(a) for a in range(1, 6)] == [10, 20, 40, 60, 60]
    assert RetryPolicy(delay_s=5, backoff=1).delay(4) == 5  # constant delay
    for bad in ({"max_attempts": 0}, {"delay_s": -1}, {"backoff": 0.5}):
        with pytest.raises(ValueError):
            RetryPolicy(**bad)


# ------------------------------------------------------------------ results & logs

def test_result_of_unknown_step_and_to_dict():
    dag = Dag()
    dag.add(Step("a", lambda ctx: ctx.result_of("zzz")))
    run = dag.run()
    assert "KeyError" in run["a"].error and "zzz" in run["a"].error
    d = run["a"].to_dict()
    assert d["status"] == "failed" and d["attempts"] == 1 and d["started_at"]
    json.dumps(d)  # serialisable
    with pytest.raises(KeyError):
        run["missing"]


def test_steps_run_inside_the_run_id_and_log_retries():
    buf = io.StringIO()
    configure_logging(json_output=True, stream=buf)
    seen = []
    dag = Dag("logged")
    dag.add(Step("a", lambda ctx: seen.append(get_run_id())))
    dag.add(Step("b", flaky(1), ("a",), RetryPolicy(max_attempts=2)))
    dag.run(run_id="run-42", sleep=lambda s: None)
    assert seen == ["run-42"]
    entries = [json.loads(x) for x in buf.getvalue().splitlines()]
    assert all(e["run_id"] == "run-42" for e in entries if e["logger"].startswith(
        "lakehouse.orchestration"))
    retry = [e for e in entries if e["level"] == "WARNING"]
    assert retry and retry[0]["step"] == "b" and retry[0]["attempt"] == 1
    finished = [e for e in entries if e["message"].startswith("Pipeline logged finished")]
    assert finished and finished[0]["run_id"] == "run-42" and finished[0]["ok"] is True


def test_dag_drives_the_real_layers():
    from lakehouse.fixtures import load_fixtures
    from lakehouse.gold.build import build_all
    from lakehouse.quality.gold_suites import GOLD_SUITES
    from lakehouse.quality.suites import run_all
    from lakehouse.reference import load_all
    from lakehouse.silver.registry import REGISTRY
    from lakehouse.storage.bronze import BronzeStore

    store = BronzeStore(":memory:")
    dag = Dag("lakehouse")
    dag.add(Step("bronze", lambda ctx: load_fixtures(store)))
    dag.add(Step("seeds", lambda ctx: load_all(store)))
    dag.add(Step("silver", lambda ctx: REGISTRY.run(store), ("bronze", "seeds")))
    dag.add(Step("gold", lambda ctx: build_all(store.con), ("silver",)))
    dag.add(Step("gold_checks",
                 lambda ctx: [s.passed for s in run_all(store.con, list(GOLD_SUITES))],
                 ("gold",)))
    run = dag.run()
    assert run.ok, [s.to_dict() for s in run.steps]
    assert run["gold"].result.skipped == {}
    assert all(run["gold_checks"].result)
    store.close()
