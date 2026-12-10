# Gold: aggregate tables

Aggregates are small, pre-summarised tables built from the [fact tables](gold-facts.md)
so dashboards don't have to scan every event. They are rebuilt in full on each run.

```bash
lakehouse gold all --db lh.duckdb          # dimensions, facts, then aggregates
lakehouse gold aggregates --db lh.duckdb   # only the aggregates (facts must exist)
```

`lakehouse gold all` builds each aggregate after the fact it needs, and skips it (with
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

A 311 service-level aggregate by department follows in Milestone 38.
