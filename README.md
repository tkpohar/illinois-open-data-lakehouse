# Illinois Open-Data Lakehouse

An end-to-end data platform built on public datasets from the **City of Chicago** and the
**State of Illinois**: ingestion, a medallion (bronze → silver → gold) lakehouse, data-quality
checks, orchestration, and analytics.

It is built step by step; see [ROADMAP.md](ROADMAP.md) for what's done and what's next, and
[CHANGELOG.md](CHANGELOG.md) for daily progress.

**Start with the [final write-up](docs/write-up.md)**: the architecture in one page, what
building it showed about the data, the lessons learned, the limits, and a map of every
document.

## Architecture

```
 Socrata APIs ──► Ingestion (Python, incremental, retries)
                       │
                       ▼
                 BRONZE  raw JSON + lineage            (DuckDB)
                       │
                       ▼
                 SILVER  typed, deduplicated, validated (DuckDB / PySpark)
                       │
                       ▼
                 GOLD    star schema & business metrics
                       │
                       ▼
          Analytics · dashboards · data-quality reports
```

Data-quality expectations run per table with `lakehouse dq` (see [docs/data-quality.md](docs/data-quality.md));
the gold layer has its own grain, key and reconciliation checks (see [docs/gold-quality.md](docs/gold-quality.md)).
Any table can be profiled column by column with `lakehouse profile` (see [docs/profiling.md](docs/profiling.md)).
Silver codes are checked against reference data (see [docs/referential-integrity.md](docs/referential-integrity.md)).
CI rebuilds the lakehouse from fixtures and checks data quality against a baseline
(see [docs/ci-data-quality.md](docs/ci-data-quality.md)).
What to do when a check fires is in the [data-quality playbook](docs/dq-playbook.md).
Crime trends by community area are analysed in a SQL notebook, run as a report or opened in Jupyter (see [docs/analysis-crime-trends.md](docs/analysis-crime-trends.md)).
311 response times by department are analysed with open requests counted against the target, not ignored (see [docs/analysis-311-response.md](docs/analysis-311-response.md)).
Taxi demand is analysed by hour and day of the week, averaged per calendar day (see [docs/analysis-taxi-demand.md](docs/analysis-taxi-demand.md)).
311 requests and crime are correlated by community area, across areas and within areas over time (see [docs/analysis-311-vs-crime.md](docs/analysis-311-vs-crime.md)).
Every headline number has one agreed definition, with its formula, caveats and a tested reference query, in the [KPI definitions](docs/kpis.md).
Those KPIs are computed in one place, the semantic metrics layer: `lakehouse metrics` shows any of them for a period and by dimension, and the dashboard and the KPI document use the same definitions (see [docs/metrics.md](docs/metrics.md)).
Every table and column is described in the generated [data catalog](docs/catalog.md), with its grain, lineage, checks and KPIs; `lakehouse catalog` shows it for a live database with row counts, and `--comment` stores the descriptions as table and column comments.
The [data governance policy](docs/governance.md) records the personal-data review of every source and column and how long each table is kept: personal fields of the Urbana arrests source are dropped before storage, `lakehouse governance review` and `scan` run in the scheduled pipeline, and `lakehouse governance retention` enforces the retention periods.
A static HTML dashboard (`lakehouse dashboard`) shows the headline numbers, the last run, data-quality status and the main charts, drawn from the same notebooks (see [docs/dashboard.md](docs/dashboard.md)).
Operating the pipeline day to day, and what to do when a run, a source or an alert fails, is in the [runbook](docs/runbook.md).
The gold star schema has date and time dimensions (see [docs/gold-dates.md](docs/gold-dates.md)), location dimensions (see [docs/gold-locations.md](docs/gold-locations.md))
and a crime-type dimension (see [docs/gold-crime-types.md](docs/gold-crime-types.md)), with crime, 311
request and taxi trip fact tables (see [docs/gold-facts.md](docs/gold-facts.md)) and
aggregates for daily crime by community area and 311 service levels by department (see [docs/gold-aggregates.md](docs/gold-aggregates.md)).
Pipeline steps are modelled as a DAG with dependencies and retries (see [docs/orchestration.md](docs/orchestration.md)),
and `lakehouse run` runs the whole pipeline through it (see [docs/run.md](docs/run.md)),
daily on GitHub Actions on the sample data (see [docs/scheduled-pipeline.md](docs/scheduled-pipeline.md)).
Each run is recorded with per-step durations, shown by `lakehouse runs` (see [docs/run-history.md](docs/run-history.md)).
Failed runs and data-quality failures raise alerts to the log, a file, a webhook (Slack-compatible) or GitHub annotations (see [docs/alerting.md](docs/alerting.md)).
Defaults for development and production are kept in config profiles, `lakehouse --profile dev|prod|ci` (see [docs/profiles.md](docs/profiles.md)).
`silver.crimes` also has a PySpark implementation with verified parity, as a scale-out path (see [docs/spark.md](docs/spark.md)).
History is reloaded by date range, window by window, with `lakehouse backfill` (see [docs/backfill.md](docs/backfill.md)).
The whole gold layer is drawn as a Mermaid ERD, generated from code (see [docs/star-schema.md](docs/star-schema.md)).
Freshness is checked per source with `lakehouse freshness` (see [docs/freshness.md](docs/freshness.md)).
Daily volumes are screened for anomalies with `lakehouse anomalies` (see [docs/anomalies.md](docs/anomalies.md)).
All check results are stored with history (see [docs/dq-results.md](docs/dq-results.md))
and rendered as an HTML report (see [docs/dq-report.md](docs/dq-report.md)).
Checks are `error` (stop the pipeline) or `warn` (report only), with fail-fast runs and a
silver DQ gate (see [docs/severity.md](docs/severity.md)).
Every silver column is documented in the generated [data dictionary](docs/data-dictionary.md).
Testing approach and the silver contract suite are described in [docs/testing.md](docs/testing.md).
Key design decisions are recorded as ADRs in [docs/adr](docs/adr/README.md), starting with
[ADR-0001: DuckDB vs Postgres](docs/adr/0001-duckdb-vs-postgres.md).

## Data sources

| Source | Dataset | Incremental column |
|---|---|---|
| Chicago Crimes (2001–present) | `ijzp-q8t2` | `updated_on` |
| Chicago 311 Service Requests | `v6vf-nfxy` | `last_modified_date` |
| Chicago Taxi Trips | `wrvz-psew` | `trip_start_timestamp` |
| Illinois: City of Urbana Police Arrests (data.illinois.gov) | `s2ps-ct5e` | `:updated_at` (Socrata system field) |

See [docs/sources.md](docs/sources.md) for keys, system fields and how to add a source.

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

lakehouse run --fixtures --db lh.duckdb            # whole pipeline offline: bronze -> gold + checks
lakehouse run                                      # whole pipeline from the live APIs
lakehouse spark crimes --export data/export --compare-db lh.duckdb  # silver.crimes on PySpark
lakehouse analysis crime-trends --db lh.duckdb --out reports/crime-trends.md  # SQL analysis notebook
lakehouse analysis 311-response --db lh.duckdb --min-requests 0     # 311 response times
lakehouse analysis taxi-demand --db lh.duckdb --min-trips 0         # taxi demand by hour/day
lakehouse analysis 311-vs-crime --db lh.duckdb                     # 311 requests vs crime
lakehouse --profile dev run                        # dev profile: offline, data/dev.duckdb
lakehouse run --alert-webhook "$WEBHOOK" --alert-format slack  # alert on failure
lakehouse runs --stats                             # run history: per-step duration metrics
lakehouse backfill --start 2024-01-01 --end 2024-06-30 --sources chicago_crimes  # reload history by month
lakehouse sources                                  # list configured sources
lakehouse ingest chicago_crimes --max-records 5000 # land raw data in bronze
lakehouse dedupe chicago_crimes --dry-run          # versions vs. distinct keys in bronze
lakehouse schema chicago_crimes                    # inferred schema of the latest run
lakehouse drift chicago_crimes                     # schema changes vs. the previous run
lakehouse export                                   # bronze -> Parquet, partitioned by ingest date
lakehouse status                                   # per-source ingestion metrics & freshness
lakehouse silver                                   # build all silver tables in dependency order
lakehouse silver crimes                            # one table (+ its downstream geo step)
lakehouse silver --full-refresh                    # rebuild instead of processing only new rows
lakehouse docs dictionary                          # regenerate docs/data-dictionary.md
lakehouse docs erd                                 # regenerate docs/star-schema.md (gold ERD)
lakehouse dq                                       # run data-quality expectation suites
lakehouse dq --gold                                # gold grain, keys and reconciliation checks
lakehouse profile silver.crimes                    # column-by-column statistics
lakehouse freshness                                # ingestion & data freshness per source
lakehouse anomalies --seasonal                     # z-score checks on daily row counts
lakehouse checks run                               # run all checks and store results
lakehouse checks latest                            # current status, failure streaks
lakehouse checks report                            # HTML data-quality report
lakehouse silver --dq-gate                         # fail a build (and skip dependents) on DQ errors
lakehouse fixtures --db ci.duckdb                  # offline fixtures -> bronze (used by CI)
lakehouse gold dates                               # gold.dim_date + gold.dim_time
lakehouse gold locations                           # community area, district, ward, location dims
lakehouse gold crime-types                         # crime-type dimension with categories
lakehouse gold requests                            # 311 fact with resolution time
lakehouse gold taxi                                # taxi trip fact (pickup/dropoff roles)
lakehouse gold aggregates                          # crime by area/day, 311 SLA by dept
lakehouse gold all                                 # dimensions, facts, then aggregates
lakehouse geo crimes --areas areas.geojson         # validate coordinates, look up community areas
lakehouse seed                                     # load reference data (community areas, districts)
pytest -q                                          # run the test suite
```

Add `--log-json` before the subcommand for JSON-lines logs; every ingestion run gets a run ID
that is stamped on its log lines and bronze rows (see [docs/logging.md](docs/logging.md)).
Bronze is append-only; query `bronze.<source>__latest` for one row per key
(see [docs/bronze-dedupe.md](docs/bronze-dedupe.md)).
Each run's inferred source schema is snapshotted for drift tracking
(see [docs/schema-snapshots.md](docs/schema-snapshots.md)), and drift between runs is graded
info / warning / breaking (see [docs/schema-drift.md](docs/schema-drift.md)).
Bronze can be exported as ingest-date-partitioned Parquet
(see [docs/parquet-export.md](docs/parquet-export.md)).
`lakehouse status` summarises freshness, volumes, API pressure and drift per source
(see [docs/status.md](docs/status.md)).
Silver is built by a dependency-ordered transform runner
([docs/silver-framework.md](docs/silver-framework.md)), incrementally by default
([docs/silver-incremental.md](docs/silver-incremental.md)). Silver tables: `silver.crimes` ([docs/silver-crimes.md](docs/silver-crimes.md)),
`silver.service_requests` ([docs/silver-311.md](docs/silver-311.md)) and
`silver.taxi_trips` ([docs/silver-taxi.md](docs/silver-taxi.md)).
Coordinates are validated and mapped to community areas with `lakehouse geo`
(see [docs/geo-cleanup.md](docs/geo-cleanup.md)).
Community areas and police districts are reference tables loaded from `seeds/`
(see [docs/reference-data.md](docs/reference-data.md)).
Changes to reference data are kept as SCD Type 2 history (see [docs/scd2.md](docs/scd2.md)).

Set `SOCRATA_APP_TOKEN` (free from the data portal) for higher API rate limits. HTTP 429 /
`Retry-After` responses are waited out automatically (see [docs/rate-limits.md](docs/rate-limits.md)).

### Docker

```bash
docker compose up                                  # offline demo: pipeline, gold checks, HTML report
docker compose --profile live up pipeline          # the pipeline against the live APIs
docker compose run --rm lakehouse status           # any CLI command
```

See [docs/docker.md](docs/docker.md).

## Project layout

```
config/sources.yaml       dataset definitions
src/lakehouse/
  ingestion/socrata.py    paginated, incremental API client with retries & rate-limit handling
  storage/bronze.py       raw layer, ingestion log, watermarks, latest-per-key view
  storage/export.py       Parquet export partitioned by ingest date
  logging_setup.py        structured logging + run IDs
  schema.py               schema inference & snapshots
  drift.py                schema-drift detection between runs
  status.py               ingestion metrics report
  silver/typing.py        declarative column typing for silver tables
  silver/crimes.py        silver.crimes
  silver/service_requests.py  silver.service_requests (311)
  silver/taxi_trips.py    silver.taxi_trips
  silver/geo.py           coordinate validation & community-area lookup
  silver/registry.py      transform registry & dependency-ordered runner
  silver/dictionary.py    data-dictionary generator
  quality/                data-quality expectations & suites (gold: gold_suites.py)
  reference.py            seed loading into the reference schema
  scd.py                  SCD Type 2 history helper
  fixtures.py             load offline fixtures into bronze
  gold/dates.py           date & time dimensions (gold)
  gold/holidays.py        US federal holiday rules
  gold/locations.py       location dimensions (gold)
  gold/crime_types.py     crime-type dimension (gold)
  gold/facts.py           fact tables (gold)
  gold/aggregates.py      aggregate tables (gold)
  gold/erd.py             star-schema ERD generator (docs/star-schema.md)
  orchestration/dag.py    pipeline DAG: dependencies, retries, run results
  orchestration/pipeline.py  the standard pipeline behind `lakehouse run`
  orchestration/history.py   run history and duration metrics (`lakehouse runs`)
  spark/                  PySpark silver.crimes (scale-out path), parity check vs DuckDB
  profiles.py             config profiles (dev / prod / ci) from config/profiles.yaml
  alerts.py               alerting hooks: failed runs and DQ failures -> log, file, webhook, GitHub
  orchestration/backfill.py  date-range backfills behind `lakehouse backfill`
  gold/build.py           build the gold layer in dependency order
  cli.py                  `lakehouse` command
seeds/                    reference-data CSVs
tests/                    unit tests (offline, fixture-based)
docs/                     design notes and guides
Dockerfile, docker-compose.yml  container image and services (docs/docker.md)
```

## License

MIT
