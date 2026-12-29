# KPI definitions (metric layer)

One agreed definition for each headline number of the lakehouse: what it means, how it is
computed from gold, what it leaves out and which way is good. A report, a dashboard
tile or a notebook that shows one of these numbers should compute it as written here, and
say so by its id (`sr_on_time_pct`, not "SLA %").

Every entry ends with a **reference query** against the gold layer (or the operational
tables). The tests run each query on the fixture lakehouse and on hand-built data with
known answers, check every table and column named here against the real schema, and
check the numbers against the analysis notebooks and gold aggregates listed under
*Reconciles with* (`tests/test_kpis.py`). A definition that drifts from the code fails CI.

The [semantic metrics module](../ROADMAP.md) (milestone 57) will turn these entries into
code, so that every consumer asks for a metric by id instead of repeating its SQL.

## Index

| Id | KPI | Unit | Good direction | Domain |
|---|---|---|---|---|
| `crimes` | Crimes | count | context | Crime |
| `crimes_per_day` | Crimes per day | count per day | context | Crime |
| `arrest_rate_pct` | Arrest rate | % | context | Crime |
| `violent_crime_share_pct` | Violent crime share | % | down | Crime |
| `domestic_share_pct` | Domestic share | % | context | Crime |
| `service_requests` | 311 service requests | count | context | 311 |
| `sr_duplicate_rate_pct` | 311 duplicate rate | % | context | 311 |
| `sr_open_requests` | Open 311 requests | count | down | 311 |
| `sr_on_time_pct` | 311 on-time rate | % | up | 311 |
| `sr_resolved_on_time_pct` | 311 on-time rate, resolved only | % | up | 311 |
| `sr_median_resolution_hours` | 311 median resolution time | hours | down | 311 |
| `taxi_trips` | Taxi trips | count | context | Taxi |
| `taxi_trips_per_day` | Taxi trips per day | count per day | context | Taxi |
| `taxi_outlier_rate_pct` | Taxi outlier rate | % | down | Taxi |
| `taxi_median_fare` | Median taxi fare | USD | context | Taxi |
| `taxi_tip_rate_pct` | Taxi tip rate | % | context | Taxi |
| `pipeline_success_rate_pct` | Pipeline success rate | % | up | Operations |
| `dq_pass_rate_pct` | Data-quality pass rate | % | up | Operations |

## Conventions

These hold for every KPI unless its entry says otherwise.

- **Period.** A KPI is computed over a period of whole days. The reference queries cover
  everything in the table; to restrict them, filter the fact's date key (for example
  `date_key BETWEEN 20260101 AND 20260131`). Rates are recomputed from the sums for the
  period, never averaged from daily or monthly rates.
- **Rates are ratios of sums.** `100 × numerator / denominator`, over the same rows. A
  zero denominator gives no value (NULL, shown as "—"), not 0%.
- **Rounding is for display only.** Queries return unrounded values. Percentages and
  hours are shown with one decimal, money with two, counts as whole numbers. Round once,
  at the end: half away from zero, as SQL `round` does.
- **Unknown members count.** Rows whose location, date or type is unknown (the `-1`
  members of the dimensions) are included in citywide totals and excluded only from
  breakdowns by that dimension. The notebooks report how many there are.
- **Duplicates are not demand.** A 311 duplicate is a further call about a problem
  already reported. It is excluded from every 311 KPI except `sr_duplicate_rate_pct`,
  which measures duplicates, and the compatibility rate `sr_resolved_on_time_pct`.
- **Outliers are not trips' characteristics.** Taxi trips flagged `is_outlier` (impossible
  distance, duration, speed or fare; see [silver taxi](silver-taxi.md)) count as trips but
  are excluded from distance, fare and tip KPIs.
- **Good direction.** *up* or *down* when a change in that direction is good news on its
  own; *context* when it depends on why (more arrests can mean more enforcement or more
  crime; more 311 requests can mean more problems or more people reporting them).
- **Analysis time.** KPIs that depend on "now" (open-request age) use the newest timestamp
  in the data, not the wall clock, so a rebuilt database gives the same answer.

## Crime

### `crimes` — Crimes

| Field | Value |
|---|---|
| Question | How many crimes were reported? |
| Definition | Crime incidents in the period, one per Chicago Police Department incident report. |
| Formula | `sum(incident_count)` |
| Unit | count |
| Source | `gold.fact_crime_incidents` |
| Grain | One row per incident (`crime_id`). |
| Dimensions | `date_key`, `time_key`, `location_key`, `crime_type_key` |
| Good direction | context |
| Caveats | Reported crimes, not all crime. Incidents are revised for months after they happen, so recent periods rise as late reports arrive. |
| Reconciles with | `crime-trends.coverage.crimes`; the sum of `gold.agg_daily_crime_by_community_area.crimes` |

```sql
SELECT sum(incident_count) AS value
FROM gold.fact_crime_incidents
```

### `crimes_per_day` — Crimes per day

| Field | Value |
|---|---|
| Question | How many crimes are reported on an average day? |
| Definition | `crimes` divided by the calendar days from the first to the last incident date, days without crimes included. |
| Formula | `sum(incident_count) / (last date - first date + 1)` |
| Unit | count per day |
| Source | `gold.fact_crime_incidents` |
| Grain | One row per incident (`crime_id`). |
| Dimensions | `location_key`, `crime_type_key` |
| Good direction | context |
| Caveats | Comparable between periods of different length, unlike `crimes`. Incidents without a date are left out of both parts. |
| Reconciles with | `crime-trends.coverage.crimes` (less `crimes_without_date`) over the days from `first_day` to `last_day` |

```sql
SELECT sum(incident_count)
       / (max(CAST(occurred_at AS DATE)) - min(CAST(occurred_at AS DATE)) + 1) AS value
FROM gold.fact_crime_incidents
WHERE occurred_at IS NOT NULL
```

### `arrest_rate_pct` — Arrest rate

| Field | Value |
|---|---|
| Question | What share of reported crimes led to an arrest? |
| Definition | Incidents with an arrest as a percentage of all incidents. |
| Formula | `100 × sum(arrest_count) / sum(incident_count)` |
| Unit | % |
| Source | `gold.fact_crime_incidents` |
| Grain | One row per incident (`crime_id`). |
| Dimensions | `date_key`, `location_key`, `crime_type_key` |
| Good direction | context |
| Caveats | The arrest flag is updated after the report; recent periods are low until it is. Strongly depends on the crime mix (narcotics incidents are nearly always arrests). |
| Reconciles with | `gold.agg_daily_crime_by_community_area.arrests` over `crimes` |

```sql
SELECT 100.0 * sum(arrest_count) / nullif(sum(incident_count), 0) AS value
FROM gold.fact_crime_incidents
```

### `violent_crime_share_pct` — Violent crime share

| Field | Value |
|---|---|
| Question | What share of reported crimes are violent? |
| Definition | Incidents whose crime type is in the *violent* category, as a percentage of all incidents. |
| Formula | `100 × sum(violent_crimes) / sum(crimes)` |
| Unit | % |
| Source | `gold.agg_daily_crime_by_community_area` |
| Grain | One row per day and community area. |
| Dimensions | `date_key`, `community_area_key` |
| Good direction | down |
| Caveats | The category comes from `gold.dim_crime_type.category` ([crime types](gold-crime-types.md)); unclassified types count in the denominator only. |
| Reconciles with | `crime-trends.monthly.violent_pct` (per month) |

```sql
SELECT 100.0 * sum(violent_crimes) / nullif(sum(crimes), 0) AS value
FROM gold.agg_daily_crime_by_community_area
```

### `domestic_share_pct` — Domestic share

| Field | Value |
|---|---|
| Question | What share of reported crimes are domestic? |
| Definition | Incidents flagged domestic as a percentage of all incidents. |
| Formula | `100 × sum(domestic_count) / sum(incident_count)` |
| Unit | % |
| Source | `gold.fact_crime_incidents` |
| Grain | One row per incident (`crime_id`). |
| Dimensions | `date_key`, `location_key`, `crime_type_key` |
| Good direction | context |
| Caveats | Domestic incidents are under-reported; a rise can mean more reporting. |
| Reconciles with | `gold.agg_daily_crime_by_community_area.domestic_crimes` over `crimes` |

```sql
SELECT 100.0 * sum(domestic_count) / nullif(sum(incident_count), 0) AS value
FROM gold.fact_crime_incidents
```

## 311 service requests

The response-time target is **72 hours** (`SLA_HOURS` in `lakehouse.gold.facts`), a
reporting convention of this project rather than an official service level.

### `service_requests` — 311 service requests

| Field | Value |
|---|---|
| Question | How many problems did residents report through 311? |
| Definition | Service requests created in the period, duplicates excluded. |
| Formula | `sum(request_count) - sum(duplicate_count)` |
| Unit | count |
| Source | `gold.fact_service_requests` |
| Grain | One row per service request (`sr_number`). |
| Dimensions | `created_date_key`, `location_key`, `owner_department`, `sr_type` |
| Good direction | context |
| Caveats | Information-only calls (no service request number) are not in the data. |
| Reconciles with | `311-response.coverage.requests` minus `311-response.coverage.duplicates` |

```sql
SELECT sum(request_count) - sum(duplicate_count) AS value
FROM gold.fact_service_requests
```

### `sr_duplicate_rate_pct` — 311 duplicate rate

| Field | Value |
|---|---|
| Question | How many 311 calls repeat a problem already reported? |
| Definition | Requests marked duplicate as a percentage of all requests, duplicates included. |
| Formula | `100 × sum(duplicate_count) / sum(request_count)` |
| Unit | % |
| Source | `gold.fact_service_requests` |
| Grain | One row per service request (`sr_number`). |
| Dimensions | `created_date_key`, `owner_department`, `sr_type` |
| Good direction | context |
| Caveats | High for visible problems that many people see (street lights out). |
| Reconciles with | `311-response.coverage.duplicates` over `311-response.coverage.requests` |

```sql
SELECT 100.0 * sum(duplicate_count) / nullif(sum(request_count), 0) AS value
FROM gold.fact_service_requests
```

### `sr_open_requests` — Open 311 requests

| Field | Value |
|---|---|
| Question | How many reported problems are still waiting? |
| Definition | Non-duplicate requests whose status is open at the analysis time. |
| Formula | `count(*) WHERE status = 'OPEN' AND NOT is_duplicate` |
| Unit | count |
| Source | `gold.fact_service_requests` |
| Grain | One row per service request (`sr_number`). |
| Dimensions | `created_date_key`, `owner_department`, `sr_type` |
| Good direction | down |
| Caveats | A snapshot, not a flow: summing it over days is meaningless. How old the open requests are is in the 311 notebook's backlog section. |
| Reconciles with | `311-response.coverage.open` |

```sql
SELECT count(*) AS value
FROM gold.fact_service_requests
WHERE status = 'OPEN' AND NOT is_duplicate
```

### `sr_on_time_pct` — 311 on-time rate

| Field | Value |
|---|---|
| Question | What share of reported problems were dealt with within the target? |
| Definition | Of the non-duplicate requests old enough to judge (created at least 72 hours before the analysis time, and either completed with a known resolution time or still open), the percentage completed within 72 hours. A request still open after 72 hours counts as missed. |
| Formula | `100 × count(completed within 72 h) / count(eligible)` |
| Unit | % |
| Source | `gold.fact_service_requests` |
| Grain | One row per service request (`sr_number`). |
| Dimensions | `created_date_key`, `owner_department`, `sr_type` |
| Good direction | up |
| Caveats | **The headline service rate.** Requests younger than the target are left out (they could still make it), and so are canceled requests. Compare with `sr_resolved_on_time_pct`: a large gap is a backlog the other rate hides ([why](analysis-311-response.md)). |
| Reconciles with | `311-response.departments.sla_pct` (per department) |

```sql
WITH as_of AS (
    SELECT greatest(max(created_at), max(closed_at), max(last_modified_at)) AS t
    FROM gold.fact_service_requests
),
eligible AS (
    SELECT f.status = 'COMPLETED' AND f.resolution_hours <= 72 AS on_time
    FROM gold.fact_service_requests f, as_of
    WHERE NOT f.is_duplicate
      AND f.created_at <= as_of.t - INTERVAL 72 HOUR
      AND (f.status = 'OPEN'
           OR (f.status = 'COMPLETED' AND f.resolution_hours IS NOT NULL))
)
SELECT 100.0 * count(*) FILTER (WHERE on_time) / nullif(count(*), 0) AS value
FROM eligible
```

### `sr_resolved_on_time_pct` — 311 on-time rate, resolved only

| Field | Value |
|---|---|
| Question | Of the requests that were closed, what share were closed within the target? |
| Definition | Requests with a resolution time of at most 72 hours as a percentage of all requests with a resolution time, duplicates and canceled requests included. |
| Formula | `100 × sum(resolved_within_sla_count) / sum(resolved_count)` |
| Unit | % |
| Source | `gold.fact_service_requests` |
| Grain | One row per service request (`sr_number`). |
| Dimensions | `created_date_key`, `owner_department` |
| Good direction | up |
| Caveats | **Compatibility only.** This is the `sla_pct` column of `gold.agg_311_sla_by_department`, kept because many city dashboards report it. It ignores open requests, so a department that leaves hard requests open looks better. Do not use it as a headline; show it next to `sr_on_time_pct` or not at all. |
| Reconciles with | `gold.agg_311_sla_by_department.sla_pct` (resolved-weighted); `311-response.departments.naive_sla_pct` is the non-duplicate, completed-only variant |

```sql
SELECT 100.0 * sum(resolved_within_sla_count) / nullif(sum(resolved_count), 0) AS value
FROM gold.fact_service_requests
```

### `sr_median_resolution_hours` — 311 median resolution time

| Field | Value |
|---|---|
| Question | How long does a typical completed request take? |
| Definition | Median hours from creation to completion of non-duplicate completed requests with a known resolution time. |
| Formula | `median(resolution_hours)` over completed, non-duplicate requests |
| Unit | hours |
| Source | `gold.fact_service_requests` |
| Grain | One row per service request (`sr_number`). |
| Dimensions | `created_date_key`, `owner_department`, `sr_type` |
| Good direction | down |
| Caveats | Only completed requests have a time, so a backlog of old open requests does not raise it; read it with `sr_on_time_pct`. A median, so it cannot be added up or averaged across departments: recompute it from the rows. |
| Reconciles with | `311-response.departments.median_hours` (per department) |

```sql
SELECT quantile_cont(resolution_hours, 0.5) AS value
FROM gold.fact_service_requests
WHERE status = 'COMPLETED' AND resolution_hours IS NOT NULL AND NOT is_duplicate
```

## Taxi

### `taxi_trips` — Taxi trips

| Field | Value |
|---|---|
| Question | How many taxi trips were taken? |
| Definition | Trips in the period, outliers included. |
| Formula | `sum(trip_count)` |
| Unit | count |
| Source | `gold.fact_taxi_trips` |
| Grain | One row per trip (`trip_id`). |
| Dimensions | `pickup_date_key`, `pickup_time_key`, `pickup_location_key`, `company`, `payment_type` |
| Good direction | context |
| Caveats | Licensed taxis only; ride-hail trips are a separate dataset not in the lakehouse. |
| Reconciles with | `taxi-demand.coverage.trips` |

```sql
SELECT sum(trip_count) AS value
FROM gold.fact_taxi_trips
```

### `taxi_trips_per_day` — Taxi trips per day

| Field | Value |
|---|---|
| Question | How many taxi trips are taken on an average day? |
| Definition | Trips with a start time divided by the calendar days from the first to the last trip date, days without trips included. |
| Formula | `count(trips with a start) / (last date - first date + 1)` |
| Unit | count per day |
| Source | `gold.fact_taxi_trips` |
| Grain | One row per trip (`trip_id`). |
| Dimensions | `pickup_location_key`, `company` |
| Good direction | context |
| Caveats | Per calendar day, as in the taxi notebook: a quiet day counts as a day with few trips, not as a missing day. |
| Reconciles with | `taxi-demand.coverage.days` as the denominator |

```sql
SELECT sum(trip_count)
       / (max(CAST(trip_start_at AS DATE)) - min(CAST(trip_start_at AS DATE)) + 1) AS value
FROM gold.fact_taxi_trips
WHERE trip_start_at IS NOT NULL
```

### `taxi_outlier_rate_pct` — Taxi outlier rate

| Field | Value |
|---|---|
| Question | What share of trip records are not plausible? |
| Definition | Trips flagged `is_outlier` as a percentage of all trips. |
| Formula | `100 × sum(outlier_count) / sum(trip_count)` |
| Unit | % |
| Source | `gold.fact_taxi_trips` |
| Grain | One row per trip (`trip_id`). |
| Dimensions | `pickup_date_key`, `company` |
| Good direction | down |
| Caveats | A data-quality KPI: it measures the records, not the service. The rules are in `outlier_reasons`. |
| Reconciles with | `taxi-demand.coverage.outlier_trips` over `taxi-demand.coverage.trips` (trips with a start) |

```sql
SELECT 100.0 * sum(outlier_count) / nullif(sum(trip_count), 0) AS value
FROM gold.fact_taxi_trips
```

### `taxi_median_fare` — Median taxi fare

| Field | Value |
|---|---|
| Question | What does a typical taxi trip cost? |
| Definition | Median metered fare of trips that are not outliers, before tips, tolls and extras. |
| Formula | `median(fare)` over clean trips |
| Unit | USD |
| Source | `gold.fact_taxi_trips` |
| Grain | One row per trip (`trip_id`). |
| Dimensions | `pickup_date_key`, `pickup_time_key`, `pickup_location_key` |
| Good direction | context |
| Caveats | Fares are metered, so this follows trip length; compare like with like (same hours, same areas). |
| Reconciles with | `taxi-demand.by_period.median_fare` (per period of the day) |

```sql
SELECT median(fare) AS value
FROM gold.fact_taxi_trips
WHERE NOT is_outlier
```

### `taxi_tip_rate_pct` — Taxi tip rate

| Field | Value |
|---|---|
| Question | How much do card-paying riders tip? |
| Definition | Tips as a percentage of fares, over clean trips paid by card or mobile app. |
| Formula | `100 × sum(tips) / sum(fare)` over clean card trips |
| Unit | % |
| Source | `gold.fact_taxi_trips` |
| Grain | One row per trip (`trip_id`). |
| Dimensions | `pickup_date_key`, `pickup_time_key`, `company` |
| Good direction | context |
| Caveats | Cash tips are not recorded, so cash trips are left out of both parts rather than counted as no tip. A ratio of sums: large fares weigh more than in the per-trip `tip_pct` column. |
| Reconciles with | `taxi-demand.by_period.tip_pct` (per period of the day) |

```sql
SELECT 100.0 * sum(tips) / nullif(sum(fare), 0) AS value
FROM gold.fact_taxi_trips
WHERE NOT is_outlier AND payment_type IN ('CREDIT CARD', 'MOBILE', 'PRCARD')
```

## Operations

### `pipeline_success_rate_pct` — Pipeline success rate

| Field | Value |
|---|---|
| Question | How reliable is the daily pipeline? |
| Definition | Of the last 30 recorded pipeline runs, the percentage that succeeded. |
| Formula | `100 × count(status = 'success') / count(*)` over the last 30 runs |
| Unit | % |
| Source | `ops.pipeline_runs` |
| Grain | One row per pipeline run (`run_id`). |
| Dimensions | `pipeline`, `trigger` |
| Good direction | up |
| Caveats | A window of runs, not of days: retried or manual runs count. `lakehouse runs --stats` shows it for any window ([run history](run-history.md)). |
| Reconciles with | `success_rate_pct` of `lakehouse.orchestration.history.run_stats(con, last=30)` |

```sql
WITH last_runs AS (
    SELECT status FROM ops.pipeline_runs
    ORDER BY started_at DESC, run_id DESC
    LIMIT 30
)
SELECT 100.0 * count(*) FILTER (WHERE status = 'success') / nullif(count(*), 0) AS value
FROM last_runs
```

### `dq_pass_rate_pct` — Data-quality pass rate

| Field | Value |
|---|---|
| Question | How much of the data passes its checks right now? |
| Definition | Of the checks whose latest result is not *skipped*, the percentage whose latest result is *pass*. Each check counts once, by its latest result. |
| Formula | `100 × count(latest = 'pass') / count(latest <> 'skipped')` |
| Unit | % |
| Source | `quality.results` |
| Grain | One row per check result (`check_run_id`, `check_name`). |
| Dimensions | `check_type`, `target` |
| Good direction | up |
| Caveats | Anomaly checks are named per day; they count as one check per series, as in the [data-quality report](dq-report.md). A warning is not a pass. |
| Reconciles with | the statuses of `lakehouse.quality.results.latest(con)` |

```sql
WITH latest AS (
    SELECT status, row_number() OVER (
        PARTITION BY check_type, target,
                     CASE WHEN check_type = 'anomaly' THEN 'z_score' ELSE check_name END
        ORDER BY checked_at DESC, rowid DESC) AS rn
    FROM quality.results
)
SELECT 100.0 * count(*) FILTER (WHERE status = 'pass')
       / nullif(count(*) FILTER (WHERE status <> 'skipped'), 0) AS value
FROM latest
WHERE rn = 1
```

## Changing a KPI

1. Change the entry here first: definition, formula, caveats and the reference query.
2. Change every consumer named under *Reconciles with* in the same commit.
3. Add a line to `CHANGELOG.md` saying which KPI changed and why; a KPI that changes
   meaning silently breaks every comparison with past reports.
4. A new KPI needs every field above, a row in the index and a query that the tests can
   run. Prefer a new id over changing the meaning of an existing one.
