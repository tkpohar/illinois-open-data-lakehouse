# Data governance: personal data review and retention policy

Which data in the lakehouse could identify a person, what we do about it, and how long
each table is kept. The tables between `generated` markers are written by
`lakehouse docs governance` from `lakehouse.governance` and checked in CI, so they always
match the code; the rest is the policy in words.

This is an engineering policy for a project built on public open data. It is not legal
advice.

## Summary

- Every source is public open data published by the City of Chicago or the City of
  Urbana. Nobody gives us data about themselves, and we collect nothing else.
- The publishers already protect privacy: crimes are published at block level, taxi
  times are rounded to 15 minutes and the taxi ID hides the medallion number. We keep
  those protections and add none back.
- **Personal attributes are never stored.** The Urbana arrests source publishes the age,
  sex, race, employment and home city, state and ZIP code of each arrested person, and
  the arrest address. `BronzeStore.write` drops those fields before a record is written.
- **Published outputs are aggregates.** The dashboard, analyses, KPIs and notebooks
  report by community area, department, hour or day, never one record, address or
  vehicle.
- **Nothing is kept longer than it is useful.** Bronze keeps the latest version of each
  record; superseded versions expire after a year and run logs after 13 months
  (`lakehouse governance retention`).
- **New fields are reviewed before they are trusted.** `lakehouse governance review`
  fails when a source publishes a field that has no sensitivity class.

## What we reviewed

Every field each source API publishes (from the Socrata metadata of the dataset, not
only the fields the fixtures contain) and every column of every table. For each, the
question was: alone or combined with other columns, could it point to a person?

### Crimes (`chicago_crimes`)

- **Published protection.** "In order to protect the privacy of crime victims, addresses
  are shown at the block level only and specific locations are not identified", and
  deriving specific addresses is prohibited by the publisher.
- **Residual risk.** `block`, the coordinates and the time of an incident, with
  `domestic = true`, can point to a household on a short block. `case_number` links to
  police records.
- **Controls.** Block and coordinates stay in silver and the crime fact for data quality
  and geographic cleanup; every published output aggregates to community area or
  citywide. We never try to derive addresses.

### 311 service requests (`chicago_311_requests`)

- **Published protection.** The requester is not published.
- **Residual risk.** `street_address` and the coordinates are the exact location of the
  request, which is often a home. With the request type (say, rodents or a building
  complaint) it says something about a household.
- **Controls.** Address-level columns are classified `location`; outputs aggregate by
  department, community area and month.

### Taxi trips (`chicago_taxi_trips`)

- **Published protection.** "The Taxi ID is consistent for any given taxi medallion
  number but does not show the number, Census Tracts are suppressed in some cases, and
  times are rounded to the nearest 15 minutes."
- **Residual risk.** `taxi_id` links all trips of one vehicle, so a driver's working
  pattern. A pickup tract and 15-minute time could single out a rider's trip for someone
  who already knows when that rider took a taxi.
- **Controls.** `taxi_id` and tract columns are classified `identifier` and `location`;
  outputs aggregate by hour, weekday and community area, and never by vehicle.

### Urbana arrests (`illinois_urbana_arrests`)

- **What it publishes.** Each arrest with the arrested person's age, sex, race,
  employment, residency and home city, state and ZIP code, and the mapped address.
- **Risk.** This is the most sensitive source: an arrest is not a conviction, and age,
  sex, race and home ZIP with an arrest date and place can identify a person in a small
  city. Race is a special category of personal data in most privacy frameworks.
- **Decision.** The lakehouse does not use any of these fields, so it does not keep
  them: they are dropped before storage (data minimisation). The source is ingested to
  bronze only; no silver or gold table is built from it.

## Sensitivity classes

Each column and source field has one class, from least to most sensitive:

<!-- generated:classes -->
| Class | Meaning |
|---|---|
| `public` | Describes an event, place or thing, not a person; safe to publish. |
| `operational` | Pipeline bookkeeping (runs, timestamps, statuses); internal. |
| `identifier` | Links a row to one real event, request, trip or vehicle; pseudonymous, but joins to other data. |
| `location` | A precise place (block, address, coordinates, census tract); can help re-identify a person together with a time. |
| `personal` | Describes a person (age, sex, race, home); never stored. |
<!-- /generated -->

A column whose name looks like it could hold personal data (address, coordinates, a
code, an ID, a name, age, sex, race, home, phone, e-mail, ...) must be listed
explicitly in `lakehouse.governance`; the tests fail otherwise. Bronze `payload` columns
take the most sensitive class of the fields stored in them. The classes are also shown
per column in the [data catalog](catalog.md).

## Classification of the lakehouse tables

Identifier and location columns by name, the others counted. Bookkeeping, operations and
quality tables are `operational` throughout. No table has a `personal` column; the
generator fails if one ever does.

<!-- generated:columns -->
| Table | Identifier | Location | Public | Operational |
|---|---|---|---|---|
| `bronze.chicago_311_requests` | `record_key` | `payload` | — | 3 |
| `bronze.chicago_crimes` | `record_key` | `payload` | — | 3 |
| `bronze.chicago_taxi_trips` | `record_key` | `payload` | — | 3 |
| `bronze.illinois_urbana_arrests` | `record_key`, `payload` | — | — | 3 |
| `reference.community_areas` | — | — | 2 | — |
| `reference.community_areas_history` | — | — | 7 | — |
| `reference.police_districts` | — | — | 2 | — |
| `reference.police_districts_history` | — | — | 7 | — |
| `silver.crimes` | `crime_id`, `case_number`, `record_key` | `block`, `x_coordinate`, `y_coordinate`, `latitude`, `longitude`, `latitude_clean`, `longitude_clean` | 14 | 4 |
| `silver.service_requests` | `sr_number`, `parent_sr_number`, `record_key` | `street_address`, `zip_code`, `latitude`, `longitude`, `latitude_clean`, `longitude_clean` | 17 | 4 |
| `silver.taxi_trips` | `trip_id`, `taxi_id`, `record_key` | `pickup_census_tract`, `dropoff_census_tract`, `pickup_latitude`, `pickup_longitude`, `dropoff_latitude`, `dropoff_longitude`, `pickup_latitude_clean`, `pickup_longitude_clean`, `dropoff_latitude_clean`, `dropoff_longitude_clean` | 19 | 5 |
| `gold.agg_311_sla_by_department` | — | — | 17 | — |
| `gold.agg_daily_crime_by_community_area` | — | — | 15 | — |
| `gold.dim_community_area` | — | — | 3 | — |
| `gold.dim_crime_type` | — | — | 12 | — |
| `gold.dim_date` | — | — | 23 | — |
| `gold.dim_location` | — | — | 11 | — |
| `gold.dim_police_district` | — | — | 4 | — |
| `gold.dim_time` | — | — | 11 | — |
| `gold.dim_ward` | — | — | 3 | — |
| `gold.fact_crime_incidents` | `crime_id`, `case_number`, `record_key` | `block`, `latitude`, `longitude` | 13 | 1 |
| `gold.fact_service_requests` | `sr_number`, `record_key` | `street_address`, `zip_code`, `latitude`, `longitude` | 22 | 1 |
| `gold.fact_taxi_trips` | `trip_id`, `taxi_id`, `record_key` | `pickup_census_tract`, `dropoff_census_tract`, `pickup_latitude`, `pickup_longitude`, `dropoff_latitude`, `dropoff_longitude` | 28 | 1 |
<!-- /generated -->

## Fields of the sources

Every field each source API publishes, by class:

<!-- generated:sources -->
| Source | Identifier | Location | Personal (never stored) | Public |
|---|---|---|---|---|
| `chicago_crimes` | `id`, `case_number` | `block`, `x_coordinate`, `y_coordinate`, `latitude`, `longitude`, `location` | — | 14 |
| `chicago_311_requests` | `sr_number`, `legacy_sr_number`, `parent_sr_number` | `street_address`, `street_number`, `street_direction`, `street_name`, `street_type`, `zip_code`, `x_coordinate`, `y_coordinate`, `latitude`, `longitude`, `location` | — | 25 |
| `chicago_taxi_trips` | `trip_id`, `taxi_id` | `pickup_census_tract`, `dropoff_census_tract`, `pickup_centroid_latitude`, `pickup_centroid_longitude`, `pickup_centroid_location`, `dropoff_centroid_latitude`, `dropoff_centroid_longitude`, `dropoff_centroid_location` | — | 13 |
| `illinois_urbana_arrests` | `incident_number` | `mapped_address` (not stored) | `age_at_arrest`, `arrestee_sex`, `arrestee_race`, `arrestee_employment`, `arrestee_residency_description`, `arrestee_home_city`, `arrestee_home_state`, `arrestee_home_zip` | 15 |
<!-- /generated -->

## Controls

1. **Minimisation at ingestion.** `personal` fields, and the fields in
   `EXCLUDED_FIELDS` (with the reason for each), are removed from every record before it
   is written to bronze. They never reach the database, the schema snapshots or the
   Parquet export. Rows stored before the policy are cleaned by
   `lakehouse governance retention --apply`.
2. **Aggregated outputs.** The dashboard, the four analyses and their notebooks, the KPI
   layer and the Markdown reports aggregate to community area, department, hour, day or
   month. Row-level columns classified `identifier` or `location` are for data quality
   and internal analysis only.
3. **Review of new fields.** `lakehouse governance review --db ...` checks every field in
   each source's latest schema snapshot against `SOURCE_FIELDS` and every risky-looking
   column name against the explicit lists, and exits 1 when something is unreviewed.
   A schema-drift alert about an added field is the prompt to run it. The scheduled
   pipeline runs it on every run.
4. **Content scan.** `lakehouse governance scan --db ...` searches every text column of
   the data layers, bronze payloads included, for e-mail addresses, phone numbers and
   social security numbers. It reports the table, column, pattern, row count and a few
   record keys, never the matched text, and exits 1 on any finding. The scheduled
   pipeline runs it on every run.
5. **Access.** The database is a local DuckDB file. The scheduled pipeline runs on the
   sample fixtures only; its artifacts (database, reports, dashboard) are kept by GitHub
   Actions for 14 days. No credentials or personal data are committed.

## Retention

<!-- generated:retention -->
| Table | Kept | Why | Enforced by |
|---|---|---|---|
| `bronze.chicago_311_requests` | Latest version forever; older versions 365 days | The latest version is the record; a superseded version is only kept to investigate a change for a year. | `lakehouse governance retention --apply` |
| `bronze.chicago_311_requests__latest` | Nothing stored | A view over its table. | — |
| `bronze.chicago_crimes` | Latest version forever; older versions 365 days | The latest version is the record; a superseded version is only kept to investigate a change for a year. | `lakehouse governance retention --apply` |
| `bronze.chicago_crimes__latest` | Nothing stored | A view over its table. | — |
| `bronze.chicago_taxi_trips` | Latest version forever; older versions 365 days | The latest version is the record; a superseded version is only kept to investigate a change for a year. | `lakehouse governance retention --apply` |
| `bronze.chicago_taxi_trips__latest` | Nothing stored | A view over its table. | — |
| `bronze.illinois_urbana_arrests` | Latest version forever; older versions 365 days | The latest version is the record; a superseded version is only kept to investigate a change for a year. | `lakehouse governance retention --apply` |
| `bronze.illinois_urbana_arrests__latest` | Nothing stored | A view over its table. | — |
| `bronze._ingestion_log` | Forever | The incremental watermark is read from it; one row per ingestion run. | — |
| `bronze._schema_drift` | Forever | Record of how each source's schema changed. | — |
| `bronze._schema_snapshots` | Forever | Schema history of each source; one row per run. | — |
| `bronze._sources` | Forever | One row per source. | — |
| `reference.community_areas` | Forever | Small lookup data from seed files; history tables are the audit trail of changes. | — |
| `reference.community_areas_history` | Forever | Small lookup data from seed files; history tables are the audit trail of changes. | — |
| `reference.police_districts` | Forever | Small lookup data from seed files; history tables are the audit trail of changes. | — |
| `reference.police_districts_history` | Forever | Small lookup data from seed files; history tables are the audit trail of changes. | — |
| `reference._seed_log` | Forever | One row per seed load. | — |
| `silver.crimes` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse silver --full-refresh` |
| `silver.service_requests` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse silver --full-refresh` |
| `silver.taxi_trips` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse silver --full-refresh` |
| `silver._build_log` | 400 days | Build statistics are only needed for recent troubleshooting and trends. | `lakehouse governance retention --apply` |
| `silver._watermarks` | Forever | One row per silver table. | — |
| `gold.agg_311_sla_by_department` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.agg_daily_crime_by_community_area` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.dim_community_area` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.dim_crime_type` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.dim_date` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.dim_location` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.dim_police_district` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.dim_time` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.dim_ward` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.fact_crime_incidents` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.fact_service_requests` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `gold.fact_taxi_trips` | Follows its inputs | Rebuilt from bronze, reference data or code; holds nothing that its inputs do not. | `lakehouse gold all` |
| `ops.pipeline_runs` | 400 days | Run history for the status page and the success rate KPI, with a year to compare with. | `lakehouse governance retention --apply` |
| `ops.pipeline_step_runs` | As long as its run | Steps belong to a run. | `lakehouse governance retention --apply` |
| `quality.check_runs` | 400 days | Check history for trends and the pass-rate KPI, with a year to compare with. | `lakehouse governance retention --apply` |
| `quality.results` | As long as its check run | Results belong to a check run. | `lakehouse governance retention --apply` |
<!-- /generated -->

`lakehouse governance retention --db ...` shows what is due to be deleted (a dry run);
`--apply` deletes it in one transaction, together with the never-stored fields of older
bronze rows; `--as-of DATE` evaluates the policy on another date. A run prints rows per
table, so it can be scheduled and its output kept as the record of what was deleted.

Why these periods:

- **Bronze, latest version forever.** The latest version *is* the record; silver and
  gold are rebuilt from it. Removing it would remove the record from the lakehouse.
- **Bronze, superseded versions for 365 days.** They only explain how a record changed
  (a reclassified crime, a reopened request). A year covers any investigation of a data
  quality incident; `lakehouse dedupe SOURCE` removes them all at once when needed.
- **Run and check history for 400 days.** The status page and the pipeline success
  rate and data-quality pass rate KPIs read recent runs; 13 months keeps a full year of
  history, so any month can be compared with the same month a year before.
- **Small audit tables forever.** The ingestion log holds the incremental watermark;
  schema snapshots and drift are the history of each source's shape; SCD2 history tables
  are the audit trail of reference data. They grow by a few rows per run.

## Takedowns and removed records

When a publisher withdraws a record, or someone asks for one to be removed:

1. `lakehouse governance forget SOURCE KEY [KEY ...] --db ...` shows how many stored
   versions of those records exist; `--apply` deletes all of them from bronze.
2. `lakehouse silver --full-refresh` and then `lakehouse gold all` rebuild silver and
   gold from bronze, so the records disappear from every table. Do not use `lakehouse run
   --full-refresh`: it also re-ingests without a watermark and could fetch a record the
   source still publishes back into bronze.
3. Parquet exports and pipeline artifacts made before the takedown still contain the
   records: delete the affected export partitions; artifacts expire within 14 days.

A known limit: bronze does not notice on its own that a source deleted a record,
because ingestion is incremental. The takedown procedure above is how it is removed.

## Review

- **When a source or field is added:** classify every field in `SOURCE_FIELDS` (from the
  dataset's published metadata, not a sample), decide whether it is needed, and add a
  reason to `EXCLUDED_FIELDS` for anything sensitive that is not. `lakehouse governance
  review` and the tests fail until this is done.
- **When a column is added:** give it a class if its name looks risky; the catalog and
  this page regenerate.
- **Once a quarter:** re-read the publishers' dataset descriptions for changed privacy
  protections, run `lakehouse governance scan` on a full database, and check that the
  retention periods still match what the status page and KPIs need.
