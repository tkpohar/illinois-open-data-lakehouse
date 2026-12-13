# Gold-layer quality checks

The gold layer has its own expectation suites (`lakehouse.quality.gold_suites`). They
prove three things about every gold table: its **grain** holds, its **keys** join, and
it **reconciles** with the layer it was built from.

```bash
lakehouse gold all --db lh.duckdb
lakehouse dq --gold --db lh.duckdb                 # every gold suite; exit 1 on a failure
lakehouse dq gold.fact_crime_incidents --db lh.duckdb   # one table
lakehouse dq --gold --db lh.duckdb --record        # also store results for the HTML report
```

They are kept apart from the silver and reference suites, so plain `lakehouse dq` and
the silver DQ gate behave exactly as before. A gold table that hasn't been built is
reported as skipped. All gold checks are `error` severity: a broken grain or a total
that doesn't reconcile is a bug in the build, not imperfect source data.

CI runs them on the fixture lakehouse after `lakehouse gold all` (the `data-quality`
job; see [CI data quality](ci-data-quality.md)).

## What is checked

| Table | Grain / uniqueness | Keys | Reconciliation |
|---|---|---|---|
| every dimension | key not NULL and unique | exactly one unknown member (-1, or 0 for `dim_location`) | `dim_time` has 1,441 rows (every minute plus unknown); `dim_date` dates are unique |
| `gold.dim_location` | `location_key` | its community-area, district and ward keys exist in their dimensions | |
| `gold.fact_crime_incidents` | `crime_id` | every dimension key not NULL and present in its dimension | rows, distinct crime IDs, arrests and domestic crimes equal `silver.crimes` |
| `gold.fact_service_requests` | `sr_number` | as above, including `closed_date_key` | rows, open requests and total resolution hours equal `silver.service_requests`; requests on the "not closed" member equal silver requests without `closed_at` |
| `gold.fact_taxi_trips` | `trip_id` | as above, pickup and dropoff roles | rows, total fares (`trip_total`), miles and outliers equal `silver.taxi_trips` |
| `gold.agg_daily_crime_by_community_area` | (`date_key`, `community_area_key`) | date and community area keys exist | crimes, arrests and domestic crimes add up to the crime fact; category columns add up to `crimes` |
| `gold.agg_311_sla_by_department` | (`month_start`, `owner_department`) | | requests, resolved, resolved-within-SLA and resolution hours add up to the 311 fact; `sla_pct` within 0–100 |

Facts also check that their 0/1 count columns (`arrest_count`, `open_count`, …) are 0
or 1, and that `incident_count` / `request_count` / `trip_count` are always 1.

The `references` checks here are also the source of the relationships drawn in the
[star-schema ERD](star-schema.md), and each table's `unique` check is its grain there.

## The `reconciles` expectation

Reconciliation uses a new expectation type, also available for any table:

```python
from lakehouse.quality.expectations import reconciles

reconciles("gold.fact_taxi_trips", "sum(trip_total)", "silver.taxi_trips", tolerance=0.01)
reconciles("gold.dim_time", "count(*)", None, "1441")   # against a constant
```

It computes `SELECT expr FROM table` and `SELECT ref_expr FROM ref_table` (or the
constant `ref_expr`) and passes when they differ by at most `tolerance` (default 0, for
counts; sums of money and hours use 0.01). The result's `failing_rows` is the absolute
difference and its sample is `(value, expected)`, so a failure reads like
`FAIL reconciles:rows=silver.taxi_trips: 1/4 rows`. It is skipped if the other table is
missing. See also the other expectation types in [data quality](data-quality.md).

## When a check fails

- **`unique:<grain>` on a fact**: a silver row was duplicated, usually by a join that
  isn't one-to-one. Look for a dimension with a repeated key (its own `unique` check
  will fail too).
- **`reconciles:rows=…`**: the fact lost or gained rows relative to silver. If the
  aggregate checks fail as well, the aggregate is just reporting the same problem.
- **`references:<key>->…`**: a key escaped its dimension. The fact builds remap these
  to the unknown member, so this means a table was changed after the build or a build
  step was skipped. Rebuild with `lakehouse gold all`.
- **`unknown_member:…`**: a dimension lost (or duplicated) its unknown row, so facts
  pointing at it would drop out of inner joins.
