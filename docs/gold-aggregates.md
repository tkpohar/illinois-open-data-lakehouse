# Gold: aggregate tables

Aggregates are small, pre-summarised tables built from the [fact tables](gold-facts.md)
so dashboards don't have to scan every event. They are rebuilt in full on each run.

```bash
lakehouse gold all --db lh.duckdb          # dimensions, facts, then aggregates
lakehouse gold aggregates --db lh.duckdb   # only the aggregates (facts must exist)
```

Aggregates today: daily crime by community area and monthly 311 service levels by
department. `lakehouse gold all` builds each aggregate after the fact it needs, and skips it (with
the reason) when that fact was skipped.

## `gold.agg_daily_crime_by_community_area`

**Grain: one row per day and community area with at least one crime.** Built from
`gold.fact_crime_incidents` joined to `dim_date`, `dim_location` and `dim_crime_type`.

The table is **sparse**: a day and area with no crimes has no row. Treat a missing row
as zero. To chart every day, left-join from `gold.dim_date`.

| Column | Type | Meaning |
|---|---|---|
| `date_key` | INTEGER | → `gold.dim_date` (-1: crimes without a date) |
| `date` | DATE | the day (NULL for -1) |
| `community_area_key` | INTEGER | → `gold.dim_community_area` (-1: area not published) |
| `community_area`, `community_area_name` | | number (1–77) and name |
| `crimes` | BIGINT | crimes that day in that area |
| `arrests`, `domestic_crimes` | BIGINT | crimes with an arrest / marked domestic |
| `violent_crimes`, `property_crimes`, `other_crimes`, `unclassified_crimes` | BIGINT | by [crime-type category](gold-crime-types.md); they add up to `crimes` |
| `index_crimes` | BIGINT | FBI index (Part I) crimes; only crimes with an FBI code can count |
| `arrest_rate_pct` | DOUBLE | `100 * arrests / crimes` for that row: **don't average it**, recompute from the sums |
| `crimes_7d` | BIGINT | crimes in this area over the 7 days ending on `date` (a trailing calendar window, so days with no row count as zero) |

### Checks

- Every crime in the fact table is counted exactly once: the build fails if
  `sum(crimes)` differs from the fact's row count (it is rolled back, leaving the
  previous version in place).
- Crimes with no date or no community area are kept on the unknown members
  (`date_key = -1`, `community_area_key = -1`), so totals still reconcile.

### Example: busiest areas over the last 30 days of data

```sql
WITH latest AS (SELECT max(date) AS d FROM gold.agg_daily_crime_by_community_area)
SELECT community_area_name,
       sum(crimes) AS crimes,
       sum(violent_crimes) AS violent,
       round(100.0 * sum(arrests) / sum(crimes), 1) AS arrest_rate_pct
FROM gold.agg_daily_crime_by_community_area, latest
WHERE date > latest.d - INTERVAL 30 DAYS
GROUP BY ALL ORDER BY crimes DESC LIMIT 10;
```

Counts are not per-capita. To compare areas fairly, divide by population from another
source.

## `gold.agg_311_sla_by_department`

**Grain: one row per month and owner department**, by the month the request was
*created*. Built from [`gold.fact_service_requests`](gold-facts.md) joined to
`dim_date`. Every request is counted exactly once (checked, as above).

| Column | Type | Meaning |
|---|---|---|
| `month_start` | DATE | first day of the month the request was created (NULL: no created date) |
| `year_month` | VARCHAR | e.g. `2026-01` (`Unknown` when `month_start` is NULL) |
| `owner_department` | VARCHAR | department responsible (`UNKNOWN` when not published) |
| `requests` | BIGINT | all requests, duplicates included |
| `open_requests`, `completed_requests`, `canceled_requests`, `duplicate_requests` | BIGINT | by status and duplicate flag |
| `resolved_requests` | BIGINT | requests with a known resolution time: **closed**, whether completed or canceled |
| `resolved_within_sla` | BIGINT | resolved in at most `sla_hours` |
| `sla_hours` | INTEGER | the threshold used (72, `SLA_HOURS`) |
| `sla_pct` | DOUBLE | `100 * resolved_within_sla / resolved_requests`; NULL when nothing is resolved |
| `total_resolution_hours` | DOUBLE | sum of resolution hours (additive: use it to re-aggregate) |
| `avg_resolution_hours` | DOUBLE | `total_resolution_hours / resolved_requests` |
| `median_resolution_hours`, `p90_resolution_hours`, `max_resolution_hours` | DOUBLE | spread of resolution time for that month and department |

### Reading it

- **Open requests are not zero hours.** `sla_pct` and the resolution statistics use
  resolved requests only. Check `open_requests` alongside them: a month with many
  still-open requests will look better than it is until those close.
- **Recent months move.** Requests created this month keep closing over the following
  weeks, so the latest months' numbers change on every rebuild.
- **Re-aggregate from the counts, not the percentages.** For a quarter or a whole
  year, sum `resolved_within_sla`, `resolved_requests` and `total_resolution_hours`,
  then divide. Medians and p90s can't be combined across rows; query
  `gold.fact_service_requests` for those over a longer period.
- The 72-hour threshold is this project's convention, not an official City of Chicago
  target ([311 fact](gold-facts.md)).

```sql
SELECT owner_department,
       sum(requests) AS requests,
       round(100.0 * sum(resolved_within_sla) / nullif(sum(resolved_requests), 0), 1)
         AS sla_pct,
       round(sum(total_resolution_hours) / nullif(sum(resolved_requests), 0), 1)
         AS avg_hours,
       sum(open_requests) AS still_open
FROM gold.agg_311_sla_by_department
WHERE month_start >= DATE '2026-01-01'
GROUP BY ALL ORDER BY requests DESC;
```
