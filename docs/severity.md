# Severity levels and fail-fast

Not every data-quality finding should stop the pipeline. A duplicate primary key means
downstream joins will double-count, so the run should **stop**. A few taxi trips with
negative fares are expected noise, so they should be **reported** and the run should go on.

## Severities

| Check family | `error` (stops a pipeline) | `warn` (reported only) |
|---|---|---|
| [Expectations](data-quality.md) | `severity="error"` (default) | `severity="warn"` |
| [Freshness](freshness.md) | age above the error threshold | age above the warn threshold |
| [Anomalies](anomalies.md) | `--severity error` (default for `lakehouse anomalies`) | `--severity warn` (default inside `lakehouse checks run`) |

Stored results ([results and history](dq-results.md)) map these to `fail` and `warn`.

### The policy in the repository's suites

- **error**: key columns (`not_null` / `unique` on IDs), accepted 311 statuses, value
  ranges that must always hold (community area 1–77, ward 1–50, …), and everything on the
  reference tables.
- **warn**: links from silver to police districts (retired districts appear in history;
  see [referential integrity](referential-integrity.md)), and every check that already
  tolerates some failure via `mostly`. That covers
  coordinates inside the Chicago box, taxi fares and durations, and missing crime
  timestamps. These are known imperfections that are handled downstream, by
  [geo cleanup](geo-cleanup.md) and [taxi outlier flags](silver-taxi.md).

A test enforces this policy: tolerant checks must be `warn`, and keys and reference data
must be `error`.

Anomalies default to **warn** in `lakehouse checks run`. Volume swings have legitimate
causes (holidays, publication delays), so they deserve a look but shouldn't block the
pipeline.

## Exit status

| Command | Exits 1 when |
|---|---|
| `lakehouse dq` | any error-severity expectation fails (`--fail-on warn`: warnings too) |
| `lakehouse freshness` | any check is `error` (`--fail-on warn`: warnings too) |
| `lakehouse anomalies` | any anomaly, unless `--severity warn` |
| `lakehouse checks run` | any `fail` (`--fail-on warn`: warnings too) |

## Fail-fast

### Check runs

```bash
lakehouse checks run --fail-fast
```

Checks run in order of cost and importance: freshness, then expectations one by one,
then anomalies. With `--fail-fast` the run **stops at the first error-severity
failure**. The checks that did run are recorded, and the output says where it stopped:

```
check run 3f2a9c1d0b7e: 6 pass, 0 warn, 1 fail, 0 skipped
  FAIL freshness   chicago_311_requests: data
stopped early (fail-fast) at freshness chicago_311_requests: data
```

Warnings never stop a run.

### Silver builds: the DQ gate

```bash
lakehouse silver --dq-gate
```

Each silver table's suite runs **immediately after its build**. An error-severity failure
raises `DataQualityError`, so the [transform runner](silver-framework.md) marks that step
`failed` and skips its dependents (e.g. `crimes_geo`), while independent tables still
build:

```
[failed] crimes: DataQualityError: silver.crimes: 1 error-severity check(s) failed: in_range:community_area
[skipped] crimes_geo: upstream not ok: crimes
silver.service_requests: 5000 rows from bronze.chicago_311_requests__latest
...
```

Warnings are logged and the step succeeds. The table itself has already been written
when the gate runs. The gate stops the damage from spreading downstream; it does not
roll the table back.

## In code

```python
from lakehouse.quality.expectations import in_range
from lakehouse.quality.gate import run_gated, gate_table

in_range("silver.taxi_trips", "tip_pct", 0, 100, mostly=0.99, severity="warn")
run = run_gated(store, sources, fail_fast=True, anomaly_severity="warn")
run.errors, run.warnings, run.stopped_at
gate_table(con, "silver.crimes")   # raises DataQualityError on errors
```
