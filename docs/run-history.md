# Pipeline run history and duration metrics

Every `lakehouse run` stores its result in the DuckDB file it ran against, so you can
see what ran, when, how long each step took and whether that is getting worse:

```bash
lakehouse runs                       # recent runs, newest first
lakehouse runs --failed              # only failed runs
lakehouse runs --run-id gh-123-1     # the steps of one run
lakehouse runs --stats               # duration metrics per step (last 30 runs)
lakehouse runs --stats --last 7 --json
```

```
2026-12-18 03:43:24  manual-1                           success      0.75s  7/7 steps ok  manual
2026-12-18 03:43:23  20261218T034323Z-94478758          success      0.75s  7/7 steps ok  cli
```

```
last 4 runs: 100.0% succeeded, median 0.75s, p95 0.83s, max 0.85s
step                               runs   ok %   median      p95      max     last
ingest_chicago_311_requests           4  100.0    0.02s    0.03s    0.04s    0.02s
...
silver                                4  100.0    0.19s    0.24s    0.25s    0.18s
gold                                  4  100.0    0.23s    0.23s    0.23s    0.22s
gold_checks                           4  100.0    0.28s    0.28s    0.28s    0.28s
```

## What is recorded

`run_pipeline` (behind `lakehouse run` and `lakehouse backfill --build`) writes two
tables in the `ops` schema after the run finishes, in one transaction:

**`ops.pipeline_runs`**, one row per run:

| Column | Meaning |
|---|---|
| `run_id` | the run id (also stamped on the bronze rows the run ingested) |
| `pipeline` | the DAG name (`lakehouse`) |
| `status` | `success`, or `failed` when any step failed, was blocked or did not run |
| `started_at`, `finished_at` | UTC |
| `duration_s` | wall-clock duration of the whole run |
| `steps`, `succeeded`, `failed`, `skipped`, `upstream_failed`, `not_run` | step counts |
| `trigger` | `--trigger` label: `cli` by default, `schedule` / `workflow_dispatch` in the [scheduled workflow](scheduled-pipeline.md), `backfill` for `backfill --build` |
| `params` | JSON: sources, `fixtures` or `api`, `full_refresh`, `dq_gate`, `select` |

**`ops.pipeline_step_runs`**, one row per step of each run: `run_id`, `pipeline`,
`step`, `step_order` (execution order), `status`, `attempts`, `started_at`,
`finished_at`, `duration_s` (all attempts and retry waits included) and `error`.

Recording a run id again (e.g. `--run-id` reused) replaces the earlier record.
`lakehouse run --no-record` skips recording. If recording fails, the error is logged and
the run's own result and exit code are unchanged.

## Duration metrics

`lakehouse runs --stats` (`history.step_stats` / `history.run_stats`) looks at the last
`--last` runs (default 30):

- **Per run:** success rate and median, p95 and max duration.
- **Per step**, over its last `--last` executions (`success` or `failed`; skipped and
  blocked steps did not run and are not counted):
  - `runs`, successes, failures and the success rate;
  - average, median (`quantile_cont` 0.5), p95 and max duration of **successful**
    executions only, so a step that fails in a second does not look fast;
  - `last`: the most recent successful duration; `last_status` (JSON) is the status of
    the most recent execution.
- **Slow steps:** a step is flagged `SLOW` when its last successful duration is more than
  `--slow-factor` (default 2) times its median and above 1 second, with at least two
  successful executions in the window. The one-second floor keeps sub-second jitter from
  counting.

## Notes

- History lives in the DuckDB file, next to the data. A fresh database (like the one in
  each scheduled GitHub Actions run) starts with no history; the uploaded
  `pipeline.duckdb` artifact contains that run's record.
- Steps run as part of a DAG ([orchestration.md](orchestration.md)); see
  [run.md](run.md) for `lakehouse run` itself.
