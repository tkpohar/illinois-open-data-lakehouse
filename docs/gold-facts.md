# Gold: fact tables

Facts hold the events, one row per thing that happened, with keys into the
[date/time](gold-dates.md), [location](gold-locations.md) and
[crime-type](gold-crime-types.md) dimensions and additive measures.

```bash
lakehouse fixtures --db lh.duckdb && lakehouse silver --db lh.duckdb   # or real ingestion
lakehouse gold all --db lh.duckdb        # all dimensions, then the facts
lakehouse gold crimes --db lh.duckdb     # only the crime fact (dimensions must exist)
lakehouse gold requests --db lh.duckdb   # only the 311 fact (dimensions must exist)
lakehouse gold taxi --db lh.duckdb       # only the taxi fact (dimensions must exist)
```

`lakehouse gold all` builds in dependency order: dates, locations, crime types, then
facts (crimes, 311 requests, taxi trips). A step whose inputs are missing (e.g. no seeds, no `silver.crimes`) is
**skipped** with the reason, along with the facts that need it. Like `lakehouse silver`,
that is not an error.

The whole gold layer, with every key, is drawn in the [star-schema ERD](star-schema.md).

Pre-summarised tables built from these facts are described in
[gold aggregates](gold-aggregates.md).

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

## `gold.fact_taxi_trips`

**Grain: one row per taxi trip** (`trip_id`), from `silver.taxi_trips`
([silver taxi trips](silver-taxi.md)). Outlier trips are **kept and flagged**, not
dropped, so totals reconcile with silver; exclude them for averages.

A trip has a pickup and a dropoff, so the fact joins the same dimension twice, in two
*roles*:

| Column | Type | Meaning |
|---|---|---|
| `trip_id` | VARCHAR | degenerate key: the trip itself |
| `pickup_date_key`, `pickup_time_key` | INTEGER | → `gold.dim_date` / `gold.dim_time`, from `trip_start_at` |
| `dropoff_date_key`, `dropoff_time_key` | INTEGER | → `gold.dim_date` / `gold.dim_time`, from `trip_end_at` |
| `pickup_location_key`, `dropoff_location_key` | INTEGER | → `gold.dim_location`, from the community area only (trips carry no district or ward); 0 when the area is not published |
| `taxi_id`, `company`, `payment_type` | VARCHAR | trip detail kept on the fact |
| `trip_start_at`, `trip_end_at` | TIMESTAMP | exact times (published rounded to 15 minutes) |
| `pickup_census_tract`, `dropoff_census_tract` | VARCHAR | as published (often withheld for privacy) |
| `trip_count` | INTEGER | always 1 |
| `trip_seconds`, `duration_minutes`, `trip_miles` | | duration and distance, additive |
| `fare`, `tips`, `tolls`, `extras`, `trip_total` | DOUBLE | dollars, additive |
| `tipped_count` | INTEGER | 1 when `tips > 0` |
| `same_area_count` | INTEGER | 1 when pickup and dropoff are the same (known) community area |
| `is_outlier`, `outlier_reasons` | | from silver's outlier rules |
| `outlier_count`, `clean_trip_count` | INTEGER | 1/0 versions of `is_outlier` and its negation |
| `avg_speed_mph`, `fare_per_mile`, `tip_pct` | DOUBLE | per-trip ratios: **don't sum or average these across trips**; recompute from the additive columns |
| `pickup_latitude` … `dropoff_longitude` | DOUBLE | community-area centroids as published |
| `record_key`, `run_id` | VARCHAR | lineage back to silver and bronze |

### Example: flows between areas

```sql
SELECT p.community_area_name AS pickup, x.community_area_name AS dropoff,
       sum(f.trip_count) AS trips,
       round(sum(f.trip_total), 2) AS revenue,
       round(sum(f.trip_miles) / (sum(f.trip_seconds) / 3600.0), 1) AS avg_mph,
       round(100.0 * sum(f.tipped_count) / sum(f.trip_count), 1) AS pct_tipped
FROM gold.fact_taxi_trips f
JOIN gold.dim_location p ON p.location_key = f.pickup_location_key
JOIN gold.dim_location x ON x.location_key = f.dropoff_location_key
WHERE NOT f.is_outlier
GROUP BY ALL ORDER BY trips DESC;
```

Trips without a published community area join the unknown location (key 0) and are
reported under `rows on unknown members`. The portal withholds areas for some trips
(for example, ones that start or end outside Chicago), so a non-zero count is expected.
