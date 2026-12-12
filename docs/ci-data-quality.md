# Data-quality checks in CI

Unit tests check functions. The CI **data-quality job** checks that the *pipeline* still
produces the data quality we expect on known data. It builds a lakehouse from the
offline fixtures, through the real CLI, on every push and pull request.

## The job (`.github/workflows/ci.yml` → `data-quality`)

```bash
lakehouse fixtures --db ci.duckdb                       # 1. fixtures → bronze, seeds → reference
lakehouse silver --db ci.duckdb --dq-gate               # 2. build silver; DQ errors fail the step
lakehouse dq --db ci.duckdb --record \
    --baseline tests/fixtures/dq_baseline.json          # 3. compare with the expected findings
lakehouse gold all --db ci.duckdb                       # 4. build the gold layer
lakehouse dq --gold --db ci.duckdb --record             # 5. gold grain, keys, reconciliation
lakehouse checks report --db ci.duckdb --out dq-report.html   # 6. HTML report, uploaded as an artifact
```

Steps 2, 3 and 5 can fail the build ([gold quality](gold-quality.md) for step 5). The report is produced and uploaded as the
`dq-report` artifact even when they do, so a failing run can be inspected.

1. **`lakehouse fixtures`** writes every file in `tests/fixtures/` into bronze through the
   normal `BronzeStore.write` path, using each source's configured key and incremental
   column. Watermarks, schema snapshots and `__latest` views are therefore exactly as
   after a real ingestion. It then loads the reference seeds (`--no-seed` skips this).
   No network is used.
2. **`lakehouse silver --dq-gate`** builds every silver table. An error-severity
   expectation failure fails that step ([severity](severity.md)).
3. **`lakehouse dq --baseline`** runs all suites and compares the non-passing results with
   the committed baseline.

Freshness and anomaly checks are not part of the job. Fixture timestamps are fixed in
the past and there is no history of daily volumes, so both would only report noise.

## The baseline

`tests/fixtures/dq_baseline.json` lists the findings the fixtures are **expected** to
produce:

```json
{
  "silver.taxi_trips": {
    "in_range:fare": "warn"
  }
}
```

The taxi fixture deliberately contains a negative fare, so that warning is expected.
The comparison fails CI in two cases:

| Finding | Meaning | Output |
|---|---|---|
| **new** | a check that should pass now warns or fails, or a warning became an error | `NEW silver.crimes: in_range:latitude (pass -> warn)` |
| **resolved** | a baseline entry now passes or got milder | `RESOLVED silver.crimes: unique:crime_id (fail -> pass); update the baseline` |

Failing on *resolved* keeps the baseline honest: it always describes the current
behaviour exactly, so a change that silently stops detecting a problem is noticed too.
Skipped checks are ignored.

When a change is **meant** to alter the findings, such as a new fixture with a
deliberate problem or a new expectation, regenerate the baseline and review the diff
in the pull request:

```bash
lakehouse fixtures --db /tmp/ci.duckdb && lakehouse silver --db /tmp/ci.duckdb
lakehouse dq --db /tmp/ci.duckdb --write-baseline tests/fixtures/dq_baseline.json
```

The same pipeline also runs in-process in `tests/test_ci_data_quality.py`, so
`pytest` catches baseline drift locally before CI does.
