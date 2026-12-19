# `lakehouse run`: the whole pipeline

`lakehouse run` runs every layer in order, as one [pipeline DAG](orchestration.md),
under a single run id:

```
ingest_<source> (one per source) ──> silver ──> gold ──> gold_checks
```

```bash
lakehouse run                                     # API ingestion, then everything
lakehouse run --fixtures --db lh.duckdb           # offline: the sample files, no network
lakehouse run --plan                              # show the steps and their order
lakehouse run --sources chicago_crimes            # only some sources
lakehouse run --select gold --with-upstream       # one step and everything it needs
lakehouse run --full-refresh --dq-gate            # ignore watermarks, gate silver on DQ
lakehouse run --fixtures --json --db lh.duckdb    # step results as JSON
lakehouse run --fixtures --json-out run.json --summary summary.md  # files for CI
```

`--json-out` writes the JSON results to a file while still printing the usual lines.
`--summary` appends a Markdown table of the steps, which is how the
[scheduled pipeline](scheduled-pipeline.md) fills in the GitHub job summary.

## Steps

| step | does | same as |
|---|---|---|
| `ingest_<source>` | new records since the source's watermark, from the Socrata API (or its fixture file with `--fixtures`) | `lakehouse ingest <source>` / `lakehouse fixtures` |
| `silver` | reference seeds and every silver table, in dependency order | `lakehouse silver` |
| `gold` | dimensions, facts and aggregates | `lakehouse gold all` |
| `gold_checks` | grain, keys and reconciliation of every gold table | `lakehouse dq --gold` |

The ingest steps don't depend on each other. `silver` waits for all of them.
`--no-gold` stops after silver; `--no-checks` skips the gold checks.

## Outcome and exit code

Each step prints one line with its status, duration and a summary:

```
run 20261215T034250Z-49aae2bf
  [success] ingest_chicago_crimes (0.02s) 5 records
  ...
  [success] silver (0.30s) 7 transforms ok, 0 skipped
  [success] gold (0.20s) 8 builds
  [success] gold_checks (0.22s) 106/106 checks passed on 12 tables
7 success in 0.81s
```

The exit code is **0** when no step failed and **1** otherwise. A step fails when:

- **ingestion** still raises after its retries;
- any **silver** transform fails, including a DQ-gate error with `--dq-gate`;
- any **gold check** with `error` severity fails.

A failed step's dependents are reported as `upstream_failed` and don't run, so a
half-ingested day is never published to gold. The other sources' ingestion still
completes, and the next run picks up from their watermarks. `--fail-fast` stops at the
first failure and reports the remaining steps as `not_run`. Sources that were never
ingested are skipped, not failed, just as in `lakehouse silver`.

## Retries

Each source is retried as a whole after a network error (`requests` errors, connection
errors, timeouts). `--ingest-retries` sets the number of attempts (default 3), and the
wait starts at `--retry-delay` seconds (default 60) and doubles each time. This sits on
top of the HTTP client's own per-request retries ([rate limits](rate-limits.md)). Other
errors are bugs or bad data, so they fail at once. The fixture files are never retried.

## Run id and lineage

The run id (generated, or `--run-id`) is attached to every log line ([logging](logging.md))
and stamped on every bronze row ingested by the run (`bronze.<source>.run_id`). It
carries through to silver and the gold facts (their `run_id` column), so any gold row
can be traced back to the run that brought it in.

All steps share one DuckDB connection to `--db`. Don't run two pipelines against the
same file at the same time.

Every run is recorded with its step durations; see [run-history.md](run-history.md)
(`lakehouse runs`, `--trigger`, `--no-record`).

Failed runs raise alerts (log, file, webhook, GitHub annotations); see
[alerting.md](alerting.md).
