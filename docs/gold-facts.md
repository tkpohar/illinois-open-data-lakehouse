# Gold: fact tables

Facts hold the events, one row per thing that happened, with keys into the
[date/time](gold-dates.md), [location](gold-locations.md) and
[crime-type](gold-crime-types.md) dimensions and additive measures.

```bash
lakehouse fixtures --db lh.duckdb && lakehouse silver --db lh.duckdb   # or real ingestion
lakehouse gold all --db lh.duckdb        # all dimensions, then the facts
lakehouse gold crimes --db lh.duckdb     # only the crime fact (dimensions must exist)
lakehouse gold requests --db lh.duckdb   # only the 311 fact (dimensions must exist)
```

`lakehouse gold all` builds in dependency order: dates, locations, crime types, then
facts (crimes, then 311 requests). A step whose inputs are missing (e.g. no seeds, no `silver.crimes`) is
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

## `gold.fact_service_requests` (311)

**Grain: one row per 311 service request** (`sr_number`), from
`silver.service_requests` ([silver 311](silver-311.md)), so the latest version of each
request. Duplicates are kept and flagged (`duplicate_count`), so filter them out if you
want distinct problems rather than calls.

| Column | Type | Meaning |
|---|---|---|
| `sr_number` | VARCHAR | degenerate key: the request itself |
| `created_date_key` | INTEGER | → `gold.dim_date`, from `created_at` |
| `created_time_key` | INTEGER | → `gold.dim_time`, from `created_at` |
| `closed_date_key` | INTEGER | → `gold.dim_date` again (a second *role*), from `closed_at`; **-1 while the request is not closed** |
| `location_key` | INTEGER | → `gold.dim_location`, from community area, police district and ward |
| `sr_type`, `sr_short_code`, `owner_department`, `origin` | VARCHAR | request detail kept on the fact |
| `status` | VARCHAR | OPEN, COMPLETED, CANCELED or UNKNOWN |
| `is_open`, `is_duplicate` | BOOLEAN | as in silver |
| `created_at`, `closed_at` | TIMESTAMP | exact times |
| `resolution_hours` | DOUBLE | hours from created to closed; NULL while open (or if closed precedes created) |
| `request_count` | INTEGER | always 1 |
| `open_count`, `completed_count`, `canceled_count`, `duplicate_count` | INTEGER | 1/0 versions of status and duplicate flag |
| `resolved_count` | INTEGER | 1 when `resolution_hours` is known: the denominator for average resolution time |
| `resolved_within_sla_count` | INTEGER | 1 when resolved in at most 72 hours (`SLA_HOURS`) |
| `street_address`, `zip_code`, `latitude`, `longitude` | | where the request was made |
| `last_modified_at`, `record_key`, `run_id` | | lineage back to silver and bronze |

### Resolution time

Average resolution time must divide by **resolved** requests, not all of them, or open
requests would count as zero hours:

```sql
SELECT d.year, d.month, f.sr_type,
       sum(f.request_count) AS requests,
       sum(f.open_count) AS still_open,
       round(sum(f.resolution_hours) / nullif(sum(f.resolved_count), 0), 1) AS avg_hours,
       round(100.0 * sum(f.resolved_within_sla_count)
             / nullif(sum(f.resolved_count), 0), 1) AS pct_within_72h
FROM gold.fact_service_requests f
JOIN gold.dim_date d ON d.date_key = f.created_date_key
GROUP BY ALL ORDER BY requests DESC;
```

Join `gold.dim_date` on `closed_date_key` to count requests by the day they were
closed. Open requests join to the unknown member (date NULL), so the rows are kept. The
build output's `rows on unknown members` therefore always includes the open requests
under `closed_date_key`. The same remapping as the crime fact applies to keys missing
from their dimension.

The 72-hour threshold is a reporting convention of this project, not an official City
of Chicago service level; each department sets its own targets per request type.

The taxi fact follows in Milestone 36.
