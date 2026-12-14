# Orchestration: the pipeline DAG

`lakehouse.orchestration` models a pipeline as a **DAG** (directed acyclic graph) of
named steps. Each step declares the steps it depends on and how often it may be
retried. The DAG works out a safe order, runs it, retries transient failures, and
reports what happened to every step.

The [silver transform registry](silver-framework.md) does the same within the silver
layer. The DAG strings whole layers together (ingest, silver, gold, checks).
`lakehouse run` (Milestone 42) will run the standard pipeline through it.

## Defining a pipeline

```python
from lakehouse.orchestration import Dag, RetryPolicy, Step

dag = Dag("lakehouse")
network = RetryPolicy(max_attempts=4, delay_s=5, backoff=2,
                      retry_on=(ConnectionError, TimeoutError))

dag.add(Step("ingest_crimes", ingest_crimes, retry=network))
dag.add(Step("seeds", load_seeds))
dag.add(Step("silver", build_silver, depends_on=("ingest_crimes", "seeds")))
dag.add(Step("gold", build_gold, depends_on=("silver",)))

@dag.step(depends_on=["gold"])
def gold_checks(ctx):
    """Grain, keys and reconciliation (lakehouse dq --gold)."""
    ...

run = dag.run(params={"db": "lh.duckdb"})
print(run.summary())          # e.g. "5 success"
```

A step is any callable taking a `RunContext`:

- `ctx.run_id` is the run's id. It is also bound for [logging](logging.md), so every log
  line a step writes carries it.
- `ctx.params` holds the parameters passed to `run()`.
- `ctx.result_of("silver")` returns what an upstream step returned.

## Order

`dag.plan()` lists steps dependencies-first. Among steps that are ready at the same
time, the order is alphabetical, so a plan never changes between runs. `dag.levels()`
groups the plan into generations; steps in one generation don't depend on each other.
`dag.validate()` (also run by `run()`) rejects unknown dependencies and cycles.

Running part of a DAG:

| call | runs |
|---|---|
| `dag.run()` | every step |
| `dag.run(["gold"])` | only `gold` (assumes its inputs exist) |
| `dag.run(["gold"], with_upstream=True)` | `gold` and everything it needs |
| `dag.run(["silver"], with_downstream=True)` | `silver` and everything built from it |

`dag.to_mermaid()` draws the DAG as a Mermaid flowchart.

## Outcomes

| status | meaning |
|---|---|
| `success` | the step returned, possibly after retries |
| `failed` | it raised on its last allowed attempt |
| `skipped` | its input doesn't exist yet (`MissingInputError`), or an upstream step was skipped. Never retried |
| `upstream_failed` | a step it depends on failed, so it did not run |
| `not_run` | `fail_fast=True` stopped the run after an earlier failure |

A failure only stops the steps that depend on it; independent branches still run.
`run.ok` is false if any step failed, couldn't run because of a failure, or was cut
off by `fail_fast`. Skips alone leave it true, just as `lakehouse silver` treats a
source that was never ingested.

Each `StepRun` records `attempts`, `duration_s`, `started_at` / `finished_at` (UTC),
the step's `result`, the last `error`, and `attempt_errors` (one message per failed
attempt). `to_dict()` gives a JSON-friendly version.

## Retries

`RetryPolicy(max_attempts, delay_s, backoff, max_delay_s, retry_on)`:

- A step runs up to `max_attempts` times. The default, 1, means no retries.
- After failed attempt *n* it waits `delay_s * backoff ** (n - 1)` seconds, capped at
  `max_delay_s`. For example, `delay_s=5, backoff=2` waits 5, 10, then 20 s. There is
  no wait after the last attempt.
- Only exceptions listed in `retry_on` are retried. Retry network errors, not bugs: a
  `KeyError` will fail the same way every time.
- `MissingInputError` is never retried.

Each retry is logged as a warning with the step and attempt number. Ingestion already
retries individual HTTP requests ([rate limits](rate-limits.md)); a step-level retry
is the next layer up, for example when a whole source is temporarily down.

`run()` accepts `sleep=` and `clock=` functions, so tests run retries instantly with a
fake clock (`tests/test_orchestration_dag.py`).
