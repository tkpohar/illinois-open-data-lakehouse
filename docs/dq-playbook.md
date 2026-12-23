# Data-quality playbook

How to run, read and respond to the lakehouse's data-quality checks. The reference pages
explain *how each check works*; this page explains **what to do** when one fires.
For failures outside data quality (ingestion, schema drift, the scheduled workflow), see
the [runbook](runbook.md).

| Check family | Reference |
|---|---|
| Expectations (not-null, unique, range, accepted values, referential integrity) | [data quality](data-quality.md), [referential integrity](referential-integrity.md) |
| Freshness (ingestion and data age) | [freshness](freshness.md) |
| Row-count anomalies | [anomalies](anomalies.md) |
| Severities, fail-fast, silver DQ gate | [severity](severity.md) |
| Stored results, history, HTML report | [results](dq-results.md), [report](dq-report.md) |
| CI on fixture data | [CI data quality](ci-data-quality.md) |

## 1. The daily routine

After the daily ingestion, run the checks, store them and render the report:

```bash
lakehouse silver --dq-gate                 # build silver; error-level findings stop dependents
lakehouse checks run                       # freshness + expectations + anomalies, stored
lakehouse checks latest                    # what is failing now, and for how long
lakehouse checks report                    # data/reports/dq-report.html
```

`lakehouse checks run` exits 1 when anything fails at **error** severity. Warnings are
recorded and shown but don't fail the run. Read the output top-down: failures come
first, each with its **streak** (consecutive runs in this state) and when it **last passed**.

| Streak | Read it as |
|---|---|
| 1× | new since the last run: investigate today |
| a few × | known, being handled, or a source-side problem you are waiting on |
| long, never passed | a check that has never been right. Fix the data, the check or the threshold, but don't leave it red |

## 2. Triage

```
error-level failure? ──yes──► stop downstream consumers, investigate now (§3)
        │no
warning? ──yes──► new (streak 1)? ──yes──► investigate within the day
        │no                 │no
        ▼                    ▼
   all green          known issue: check its ticket/note, watch the trend
```

Severity is decided in code, not on the day. If a check keeps firing for something that
is genuinely acceptable, change its severity or tolerance in a reviewed commit (§5). Don't
ignore it.

## 3. Runbooks by check

Every runbook starts the same way: look at the stored history, then at the data.

```bash
lakehouse checks history --target silver.crimes --limit 20
lakehouse checks history --check unique:crime_id
lakehouse profile silver.crimes --columns community_area district
```

### Not-null / unique on a key — `error`

*Meaning:* rows without an ID, or several rows for one ID, so joins break or double-count.
*Usual causes:* a source schema change (renamed key column), a bad incremental build, a
bug in a silver transform.

1. Check for schema drift on the source: `lakehouse drift chicago_crimes`.
2. Compare bronze versions with silver rows: `lakehouse dedupe chicago_crimes --dry-run`.
3. Rebuild from scratch to rule out an incremental-build problem:
   `lakehouse silver crimes --full-refresh --dq-gate`.
4. If the source changed its key, update `config/sources.yaml` and the column spec. A
   reviewed code change, never a hot fix in the database.

### Range / accepted values — `error` or `warn`

*Meaning:* values outside what the column can hold (community area 0, unknown 311 status).
The result's `sample` lists the offending values.

1. Read the sample in `lakehouse dq <table>` (or `lakehouse dq --json`).
2. **New legitimate value** (e.g. a new 311 status spelling): add it to the mapping
   (`STATUS_MAP`) or the accepted list, with a test.
3. **Garbage from the source**: keep the check red or yellow and record it. Silver never
   drops rows, so downstream filters on the flag or value.
4. **Our bug** (wrong cast, wrong column): fix the transform, then rebuild with `--full-refresh`.

### Referential integrity — community areas `error`, districts `warn`

*Meaning:* a code that doesn't exist in the reference tables, so rows vanish from joins.

1. Were the seeds loaded? Skipped integrity checks mean `lakehouse seed` has not run.
2. List the orphans (see the SQL in [referential integrity](referential-integrity.md)).
3. Retired police districts (13, 21, 23) in historical data are **expected** warnings.
   Anything else on districts, and every community-area orphan, is a real finding.
4. If the reference data is wrong, fix the seed CSV. History is kept
   ([SCD2](scd2.md)), so nothing is lost.

### Freshness — ingestion

*Meaning:* the pipeline hasn't run successfully within the threshold.

1. Look at recent runs: `lakehouse status` (last run per source, duration, errors in logs
   by `run_id`, see [logging](logging.md)).
2. Run the ingestion by hand with JSON logs:
   `lakehouse --log-json ingest chicago_crimes --max-records 1000`.
3. Typical causes: scheduler not running, API outage, rate limiting
   ([rate limits](rate-limits.md)), expired app token.

### Freshness — data

*Meaning:* our runs succeed, but the **newest record** is too old, so the source stopped
publishing or our incremental filter stopped seeing new rows.

1. Compare the watermark with the portal: does the source itself show newer records?
2. If the portal has newer data but we don't, check the incremental column and
   watermark. Try `lakehouse ingest <source> --full --max-records 1000` and compare.
3. If the portal itself is stale, it's an upstream outage. Note it and watch the streak.
   The thresholds already allow for normal publishing delay ([freshness](freshness.md)).

### Row-count anomaly — `warn` by default

*Meaning:* a day's volume is far outside its recent baseline.

```bash
lakehouse anomalies events:silver.crimes --days 14 --seasonal --window 56
lakehouse anomalies ingestion:chicago_311_requests --days 7
```

1. **Low on the newest event days**: usually publishing delay, not loss. Compare
   with a re-run in a few days.
2. **Spike in ingestion volume**: often a re-publication (the source updated many old
   records). Check `lakehouse dedupe <source> --dry-run`. Superseded versions are normal.
3. **Weekday pattern** flagged as anomalous: use `--seasonal`.
4. **Holidays, weather, events**: real-world causes. Note them, no fix needed.

### Silver DQ gate stopped a build

`lakehouse silver --dq-gate` printed `[failed] <table>: DataQualityError ...` and skipped
the dependents. The table **was** written. The gate stops the damage spreading but does
not roll back.

1. Run the table's suite to see every failing check: `lakehouse dq silver.crimes`.
2. Fix as per the runbooks above, then re-run the step and its dependents:
   `lakehouse silver crimes --dq-gate`.

### CI `data-quality` job failed

The [CI job](ci-data-quality.md) compares fixture results with
`tests/fixtures/dq_baseline.json`.

- `NEW ...`: your change created a finding on known data. Usually a bug: fix the code.
- `RESOLVED ...`: your change removed an expected finding. Make sure that was intended
  (e.g. a check was deliberately relaxed), then regenerate the baseline:

```bash
lakehouse fixtures --db /tmp/ci.duckdb && lakehouse silver --db /tmp/ci.duckdb
lakehouse dq --db /tmp/ci.duckdb --write-baseline tests/fixtures/dq_baseline.json
```

The baseline diff is part of the pull request and gets reviewed like code. The
`dq-report` artifact of the failed run shows the details.

## 4. Changing a threshold, severity or tolerance

Change it in a reviewed commit, together with the reason:

| To change | Where |
|---|---|
| expectation bounds, `mostly`, `severity` | `src/lakehouse/quality/suites.py` |
| freshness thresholds | `config/sources.yaml` → `freshness:` |
| anomaly window / threshold / seasonality | CLI flags of `lakehouse anomalies` / `checks run` |
| taxi outlier rules | `src/lakehouse/silver/taxi_trips.py` |

Rules of thumb:

- Don't loosen a check just to turn it green. Loosen it when the data is **legitimately**
  like that, and write down why (code comment or commit message).
- A tolerant check (`mostly < 1`) should be `warn`. A test enforces this.
- Keys, statuses and reference data stay `error`.

## 5. Adding a new check

1. Add the expectation to the table's suite (`lakehouse.quality.suites.SUITES`). Choose
   the severity consciously.
2. Run it on real data: `lakehouse dq <table>`, and profile the column first
   (`lakehouse profile <table> --columns <col>`) to pick sensible bounds.
3. Add a test with a passing and a failing case.
4. Run the fixture pipeline. If the new check fires on fixture data, decide whether the
   fixture or the check is wrong, then update the baseline (§3, CI) in the same PR.

## 6. Where to look

| Question | Command |
|---|---|
| What is failing now? | `lakehouse checks latest` |
| Since when? | `lakehouse checks history --check <name>` |
| Is quality getting better or worse? | `lakehouse checks trend --days 30` |
| What does the column look like? | `lakehouse profile <table> --columns <col>` |
| Is the source current? | `lakehouse freshness` |
| Did the schema change? | `lakehouse drift <source>` |
| Shareable overview | `lakehouse checks report` |
