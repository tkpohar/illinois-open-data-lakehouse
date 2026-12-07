# Gold: fact tables

Facts hold the events, one row per thing that happened, with keys into the
[date/time](gold-dates.md), [location](gold-locations.md) and
[crime-type](gold-crime-types.md) dimensions and additive measures.

```bash
lakehouse fixtures --db lh.duckdb && lakehouse silver --db lh.duckdb   # or real ingestion
lakehouse gold all --db lh.duckdb        # all dimensions, then the facts
lakehouse gold crimes --db lh.duckdb     # only the crime fact (dimensions must exist)
```

`lakehouse gold all` builds in dependency order: dates, locations, crime types, then
facts. A step whose inputs are missing (e.g. no seeds, no `silver.crimes`) is
**skipped** with the reason, along with the facts that need it. Like `lakehouse silver`,
that is not an error.

## `gold.fact_crime_incidents`

**Grain: one row per crime** (`crime_id`), from `silver.crimes`, so the latest version of
each record ([bronze dedupe](bronze-dedupe.md)).

| Column | Type | Meaning |
|---|---|---|
| `crime_id` | BIGINT | degenerate key: the crime itself |
| `case_number` | VARCHAR | CPD case number |
| `date_key` | INTEGER | → `gold.dim_date`, from `occurred_at` |
| `time_key` | INTEGER | → `gold.dim_time`, from `occurred_at` (Chicago local time) |
| `location_key` | INTEGER | → `gold.dim_location`, from community area, district and ward |
| `crime_type_key` | BIGINT | → `gold.dim_crime_type`, from IUCR, primary type and description |
| `occurred_at` | TIMESTAMP | exact time (the dimensions hold day and minute) |
| `block`, `location_description`, `beat` | VARCHAR | low-cardinality detail kept on the fact |
| `arrest`, `domestic` | BOOLEAN | as reported |
| `incident_count` | INTEGER | always 1, so it can be summed |
| `arrest_count`, `domestic_count` | INTEGER | 1/0 versions of the flags, so they can be summed |
| `latitude`, `longitude` | DOUBLE | as published (see [geo cleanup](geo-cleanup.md) for validated coordinates) |
| `updated_at`, `record_key`, `run_id` | | lineage back to silver and bronze |

### Keys always join

Keys are computed with the same helpers the dimensions use (`date_key_sql`,
`time_key_sql`, `location_key_sql`, `crime_type_key_sql`), so no lookup is needed.
After the build, any key that doesn't exist in its dimension is set to that dimension's
**unknown member**. Examples are a crime dated before `dim_date` starts, or a location
combination that appeared after `dim_location` was last built. The number of such rows
is reported (`keys not in their dimension, set to unknown`), as are all rows that end up
on an unknown member.

So **inner joins never drop a crime**:

```sql
SELECT d.year, l.community_area_name, c.category,
       sum(f.incident_count) AS crimes, sum(f.arrest_count) AS arrests,
       round(100.0 * sum(f.arrest_count) / sum(f.incident_count), 1) AS arrest_rate_pct
FROM gold.fact_crime_incidents f
JOIN gold.dim_date d USING (date_key)
JOIN gold.dim_location l USING (location_key)
JOIN gold.dim_crime_type c USING (crime_type_key)
GROUP BY ALL ORDER BY crimes DESC;
```

Rebuilding is a full `CREATE OR REPLACE` in one transaction. Build the dimensions first
(`lakehouse gold all` does) so new dates and combinations get their own rows instead of
the unknown member.

The 311 and taxi facts follow in Milestones 35 and 36.
