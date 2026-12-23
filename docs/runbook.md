# Runbook: operating the pipeline

How to run the lakehouse day to day, and what to do when something fails. Each section
starts with the first command to run and links to the detailed page. Commands use the
`prod` profile ([profiles.md](profiles.md)), which sets the database
(`data/lakehouse.duckdb`), JSON logs and the DQ gate. Without a profile, add
`--db PATH` instead.

## Quick reference

| Symptom | First command | Details |
|---|---|---|
| Alert `pipeline_failed` | `lakehouse --profile prod runs --failed` | [Failed run](#a-run-failed) |
| Alert `dq_failure` | `lakehouse --profile prod checks latest` | [Data-quality failure](#data-quality-failure) |
| Alert `dq_warning` | `lakehouse --profile prod checks latest` | [dq-playbook.md](dq-playbook.md) |
| Ingestion step failed | `lakehouse --profile prod status` | [Ingestion failed](#ingestion-failed) |
| Rate limited (HTTP 429) | `lakehouse --profile prod status` | [Rate limits](#rate-limited) |
| Breaking schema drift | `lakehouse --profile prod drift SOURCE` | [Schema drift](#schema-drift) |
| Data looks stale | `lakehouse --profile prod freshness` | [Stale data](#stale-data) |
| A day or month is missing | `lakehouse --profile prod backfill --start .. --end .. --plan` | [Gaps](#missing-history) |
| Duplicate versions in bronze | `lakehouse --profile prod dedupe SOURCE --dry-run` | [bronze-dedupe.md](bronze-dedupe.md) |
| A run got slower | `lakehouse --profile prod runs --stats` | [Slow runs](#slow-runs) |
| Scheduled workflow red | the job summary on GitHub | [Scheduled pipeline](#the-scheduled-workflow) |

## The pipeline

```bash
lakehouse --profile prod run --plan
```

```
1. ingest_<source>   one per source in config/sources.yaml, in parallel levels
2. silver            reference seeds and every silver table
3. gold              dimensions, facts and aggregates
4. gold_checks       grain, keys and reconciliation (dq --gold)
```

Each step ends in one of these statuses ([orchestration.md](orchestration.md)):

| Status | Meaning | Action |
|---|---|---|
| `success` | done | none |
| `failed` | raised after its retries, or its outcome is a failure (DQ errors) | see the sections below |
| `upstream_failed` | a step it depends on failed; it did not run | fix the upstream step |
| `skipped` | its input does not exist yet (e.g. a source never ingested) | none, unless unexpected |
| `not_run` | `--fail-fast` stopped the run before it | re-run after the fix |

`lakehouse run` exits **0** when nothing failed, **1** otherwise
([run.md](run.md#outcome-and-exit-code)). Failed steps never publish to gold: gold is
only rebuilt when silver succeeded.

## Daily routine

The [scheduled workflow](scheduled-pipeline.md) runs the pipeline every day (on the sample
data until it is switched to the live portals, as that page describes). Nobody needs to
do anything when it is green. To look at a deployment by hand:

```bash
lakehouse --profile prod runs --limit 5          # did the last runs succeed?
lakehouse --profile prod status                  # rows, last ingest, errors per source
lakehouse --profile prod freshness               # ingestion and data freshness
lakehouse --profile prod checks latest           # what is failing now, and since when
```

Run history, alerts and check results live in the database itself (`ops.pipeline_runs`,
`ops.pipeline_step_runs`, `ops.alerts`, the check-history tables), so these commands
work against any copy of it, such as a database downloaded from a workflow artifact.

## A run failed

1. Find the run and the failed steps:

   ```bash
   lakehouse --profile prod runs --failed --limit 5
   lakehouse --profile prod runs --run-id RUN_ID
   ```

   The step error is stored with the step. With JSON logs, every log line of the run
   carries its `run_id` ([logging.md](logging.md)), so `grep RUN_ID` on the logs gives
   the traceback.

2. Go to the section for the **first** failed step. Steps marked `upstream_failed`
   need no separate fix.

3. After the fix, re-run. The pipeline is incremental: ingestion resumes from each
   source's watermark and silver processes only changed records, so a plain re-run does
   only the missing work:

   ```bash
   lakehouse --profile prod run --trigger manual
   ```

   To re-run only part of it, select steps; `--with-upstream` adds what they need:

   ```bash
   lakehouse --profile prod run --select gold gold_checks     # rebuild and check gold
   lakehouse --profile prod run --select silver --with-upstream --sources chicago_crimes
   ```

## Ingestion failed

The step `ingest_<source>` failed after `--ingest-retries` attempts.

```bash
lakehouse --profile prod status --json           # last run, watermark, request and rate-limit counts
lakehouse --profile prod ingest chicago_crimes --max-records 100 --db /tmp/probe.duckdb
```

The second command is a small probe into a scratch database, so it does not touch the
production watermark. The traceback is in the run's logs and in
`runs --run-id RUN_ID`. Then decide by the error:

| Error | Cause | Fix |
|---|---|---|
| connection error, timeout, 5xx | portal or network outage | wait, re-run; other sources are unaffected |
| `RateLimitError` | throttled | [Rate limited](#rate-limited) |
| HTTP 400 on `$where` / `$order` | a column used for paging or the watermark was renamed | [Schema drift](#schema-drift), then fix `config/sources.yaml` |
| HTTP 404 | dataset id moved | update `dataset_id` in `config/sources.yaml` ([sources.md](sources.md)) |
| error raised from parsing or bronze | a bug or unexpected payload | reproduce with the probe, fix, add a fixture test |

A source's records are collected before anything is written, so an ingestion that fails
mid-fetch writes nothing and leaves the watermark where it was. Bronze is append-only,
so re-running is always safe.

## Rate limited

The client already honours `Retry-After` and backs off
([rate-limits.md](rate-limits.md)). It fails only when it is asked to wait longer than
`max_retry_after` or is throttled too many times in a row.

- Set `SOCRATA_APP_TOKEN` in the environment that runs the pipeline. Requests without a
  token share a small, anonymous quota.
- Lower the batch with `--max-records`, or spread a large load out with a
  [backfill](backfill.md) by month.
- Re-run later; the watermark resumes where the last run stopped.

## Schema drift

Ingestion snapshots each source's schema and compares it with the previous run
([schema-drift.md](schema-drift.md)).

```bash
lakehouse --profile prod drift chicago_crimes
lakehouse --profile prod drift chicago_crimes --history
```

| Severity | Typical change | Action |
|---|---|---|
| info | new field, field became nullable | add it to the silver column spec if useful |
| warning | field missing (removed, renamed, or all null this run); type widened | check whether it is gone in the next run; a rename shows as one field removed and one added; cast failures show up in `checks latest` |
| breaking | incompatible type (`boolean` → `integer`, ...) | update the silver spec |

When a field is really gone or renamed, update the silver column spec (and
`event_column` / `incremental_column` in `config/sources.yaml` if it is one of those),
regenerate the docs and rebuild with `--full-refresh`.
`lakehouse ingest SOURCE --fail-on-drift breaking` makes ingestion fail on such a change
instead of only recording it.

After changing a silver column spec:

```bash
lakehouse docs dictionary
lakehouse docs erd
lakehouse --profile prod run --full-refresh --select silver gold gold_checks
```

## Data-quality failure

A `dq_failure` alert comes from the silver DQ gate (`silver` step) or from the gold
checks (`gold_checks` step). [dq-playbook.md](dq-playbook.md) has a runbook for each
kind of check. In short:

```bash
lakehouse --profile prod checks latest                     # failing checks
lakehouse --profile prod checks history --target silver.crimes --limit 20
lakehouse --profile prod profile silver.crimes --columns community_area district
```

- **Bad source data** (nulls in a key, values out of range): the source is wrong, not
  the pipeline. Leave the gate failing so gold is not published with it. Raise it with the
  data owner and, if the data is acceptable after all, change the threshold or severity
  ([dq-playbook.md](dq-playbook.md#4-changing-a-threshold-severity-or-tolerance)).
- **A bug in a transform**: fix it and re-run with `--full-refresh` for the affected
  table.
- **Gold reconciliation**: gold totals no longer match silver. This usually follows a
  silver change; rebuild with `lakehouse --profile prod run --select gold gold_checks`.

## Stale data

```bash
lakehouse --profile prod freshness --fail-on warn
lakehouse --profile prod anomalies ingestion:chicago_311_requests --days 7
```

- **Ingestion stale** (no successful run recently): check that the scheduled workflow
  ran ([The scheduled workflow](#the-scheduled-workflow)) and that ingestion succeeded.
- **Data stale** (runs succeed but the newest event is old): the portal is behind. This is
  often normal for some datasets, which publish with a delay. Compare with the policy in
  [freshness.md](freshness.md) before acting.
- **Row-count anomaly**: a day with far fewer rows than usual often means a partial
  load; backfill that day.

## Missing history

```bash
lakehouse --profile prod backfill --start 2026-11-01 --end 2026-11-30 --sources chicago_crimes --plan
lakehouse --profile prod backfill --start 2026-11-01 --end 2026-11-30 --sources chicago_crimes --build
lakehouse --profile prod backfill --history
```

Windows that already succeeded are skipped, so an interrupted backfill is resumed by
running the same command again. A backfill does not move the daily watermark.
Afterwards, `dedupe` compacts any re-loaded versions ([backfill.md](backfill.md)).

## Slow runs

```bash
lakehouse --profile prod runs --stats --last 30
```

Steps whose last duration is above the slow factor (default 2x the median) are flagged
([run-history.md](run-history.md)). Usual causes:
- a large catch-up after an outage (ingestion);
- a `--full-refresh` (silver);
- bronze growing with superseded versions, which `dedupe` fixes.

The [Spark path](spark.md) exists for when one machine is no longer enough.

## The scheduled workflow

`.github/workflows/pipeline.yml` runs daily and on demand
([scheduled-pipeline.md](scheduled-pipeline.md)).

- **Red run**: open the run on GitHub. The job summary has the step table, failed steps
  are annotated (`--alert-github`), and the database, run JSON and DQ report are uploaded
  as artifacts. Download the database to run the commands above against it with
  `--db`.
- **Re-run**: "Re-run failed jobs" on GitHub, or start the workflow by hand
  (`workflow_dispatch`).
- **Did not run**: GitHub pauses scheduled workflows in repositories with no recent
  activity; re-enable it on the Actions tab.

## Alerts not arriving

Sinks that fail are logged as warnings and recorded in `ops.alerts.failed_sinks`. A failing
sink never changes the run's exit code ([alerting.md](alerting.md)).

- Check `LAKEHOUSE_ALERT_WEBHOOK` / `LAKEHOUSE_ALERT_FORMAT` (or the repository secret
  and variable).
- A malformed webhook URL makes `run` exit 1 **before** it starts.
- `--no-alerts` turns alerting off; check it is not in the command or the workflow.

## Local reproduction

Every failure that does not need the live portals can be reproduced offline on the
sample data:

```bash
lakehouse --profile dev run                       # data/dev.duckdb from the fixtures
lakehouse --profile dev checks latest
```

Or with Docker, without a Python setup ([docker.md](docker.md)):

```bash
docker compose run --rm demo
```

## Escalation checklist

Before handing a problem over, collect:
- the run id;
- the output of `runs --run-id RUN_ID --json`;
- the failing checks (`checks latest --json`);
- the drift report if any (`drift SOURCE --json`);
- the commit SHA the pipeline ran on.
