# Final write-up: architecture, findings and lessons learned

What this project built, what building it showed about the data, and what it taught
about building data platforms. It closes the first six phases of the
[roadmap](../ROADMAP.md); the day-by-day record is the [changelog](../CHANGELOG.md).

The tables marked `generated` are counted from the code by `lakehouse docs writeup` and
checked in CI, so they stay true as the project grows.

## In one paragraph

An end-to-end lakehouse over four public datasets, Chicago crimes, 311 service
requests and taxi trips and Urbana police arrests, built on DuckDB in Python. Records
arrive incrementally from the Socrata APIs into an append-only **bronze** layer, are
typed, cleaned and validated into **silver**, and modelled into a **gold** star schema
with facts, dimensions and aggregates. Data-quality checks gate every layer, a DAG runs
the pipeline daily on GitHub Actions, and the analytics layer (four SQL analyses, a
metrics layer, a dashboard, a catalog and a governance policy) reads only from gold.
Everything runs offline on sample fixtures, so every feature is tested in CI without
network access.

## By the numbers

<!-- generated:numbers -->
| | |
|---|---|
| **Roadmap** | 60 of 65 milestones done |
| **Sources** | 4 Socrata datasets (City of Chicago, City of Urbana) |
| **Tables** | 34 tables and 4 views with 425 columns, 12 of them in the gold star schema |
| **Silver transforms** | 7 steps in the transform registry |
| **Data-quality checks** | 147 expectations on 17 tables, plus freshness and volume anomaly checks |
| **KPIs** | 18 metrics, each defined once in the semantic layer |
| **Analyses** | 4 SQL notebooks, each also a report and a Jupyter notebook |
| **CLI** | 28 `lakehouse` commands |
| **Tests** | 757 test functions in 60 files, all offline |
| **CI** | 5 GitHub Actions jobs, one of them the daily scheduled pipeline |
| **Documentation** | 57 pages under `docs/` |
| **Privacy** | 8 personal fields dropped before storage |
<!-- /generated -->

## Architecture

```mermaid
flowchart LR
  subgraph sources[Socrata APIs]
    crimes[Chicago crimes]
    sr[Chicago 311]
    taxi[Chicago taxi trips]
    arrests[Urbana arrests]
  end
  subgraph lakehouse[DuckDB lakehouse]
    bronze[(bronze<br>raw JSON, every version)]
    reference[(reference<br>seed CSVs, SCD2 history)]
    silver[(silver<br>typed, cleaned, latest)]
    gold[(gold<br>star schema)]
    ops[(ops + quality<br>runs and check results)]
  end
  subgraph use[Consumers]
    metrics[metrics layer]
    analyses[SQL analyses and notebooks]
    dashboard[HTML dashboard]
    catalog[catalog and governance]
  end
  sources -->|incremental, rate-limited| bronze
  bronze --> silver
  reference --> silver
  silver --> gold
  reference --> gold
  gold --> metrics --> dashboard
  gold --> analyses --> dashboard
  lakehouse -.-> catalog
```

| Layer | What it holds | Key decisions | Read more |
|---|---|---|---|
| Ingestion | Socrata clients per source, incremental by a watermark column | Retries with backoff, `Retry-After` on HTTP 429, a run id on every log line and row | [sources](sources.md), [rate limits](rate-limits.md), [logging](logging.md) |
| Bronze | Every version of every record as raw JSON, plus lineage columns | Append-only; a `__latest` view picks one version per key; schema snapshot and drift check per run; personal fields never stored | [dedupe](bronze-dedupe.md), [schema drift](schema-drift.md), [governance](governance.md) |
| Reference | Community areas and police districts from seed CSVs | Slowly changing dimension (type 2) history, loads skipped when the file is unchanged | [reference data](reference-data.md), [SCD2](scd2.md) |
| Silver | One typed row per record, latest version only | Declarative column specs, cast failures counted rather than raised, incremental builds by watermark, coordinate cleanup, a transform registry in dependency order | [framework](silver-framework.md), [incremental](silver-incremental.md), [geo](geo-cleanup.md), [dictionary](data-dictionary.md) |
| Gold | Date, time, location and crime-type dimensions; crime, 311 and taxi facts; two aggregates | Stable surrogate keys, an explicit unknown member, additive count columns, one grain per table | [star schema](star-schema.md), [facts](gold-facts.md), [aggregates](gold-aggregates.md) |
| Quality | Expectations per table, freshness, volume anomalies, referential integrity | Severities (error stops dependents, warn reports), results stored with history, a baseline compared in CI | [data quality](data-quality.md), [severity](severity.md), [playbook](dq-playbook.md) |
| Orchestration | A DAG of steps with retries, run history, alerts, backfills | One command (`lakehouse run`) for the whole pipeline; profiles for dev, prod and CI; Docker image | [orchestration](orchestration.md), [run](run.md), [runbook](runbook.md) |
| Analytics | Four analyses, 18 KPIs, a dashboard, a catalog, a governance policy | Every number from one definition in the metrics layer; generated documents checked in CI | [KPIs](kpis.md), [metrics](metrics.md), [dashboard](dashboard.md), [catalog](catalog.md) |

Why DuckDB rather than Postgres is recorded in [ADR-0001](adr/0001-duckdb-vs-postgres.md):
the workload is analytical and batch, and an embedded columnar engine needs no server,
which suits CI and ephemeral containers. The cost is a single writer per database file.
`silver.crimes` also has a PySpark implementation with verified parity as the
[scale-out path](spark.md).

## What the analyses answer

Each analysis is a SQL notebook over gold: it runs as a Markdown report, as a Jupyter
notebook, and from the scheduled pipeline.

| Analysis | Question | Method worth knowing |
|---|---|---|
| [Crime trends](analysis-crime-trends.md) | Which community areas have the most crime, how does the city change month to month, and which areas are rising or falling? | Partial months are marked and left out of changes; a change is called rising or falling only when `abs(z) >= 2` for the two counts |
| [311 response times](analysis-311-response.md) | How fast does each department resolve requests, and how many meet a 72-hour target? | Open requests count against the target once older than it, instead of disappearing from the average |
| [Taxi demand](analysis-taxi-demand.md) | When are taxis used, by hour and day of the week? | Averages per calendar day, not totals; ratios such as speed and tip rate recomputed from totals |
| [311 vs crime](analysis-311-vs-crime.md) | Do areas with more 311 requests have more crime? | Rank correlation with a Fisher confidence interval, across areas and within areas over time, with area size controlled for |

**What they say about Chicago is not in this repository.** Every run in this project, in
CI and in the scheduled pipeline, is on the sample fixtures: a handful of records per
source, designed to exercise edge cases, not to be representative. The numbers those
runs print are tests of the method, not findings. Against the live datasets, run
`lakehouse run` (see the [runbook](runbook.md)) and then the analyses on the production
database.

## Findings about the data

What building the platform showed about the sources. Each is handled in code and
documented on the page linked.

- **Source protections shape what can be analysed.** Crimes are published at block
  level, minus the most recent seven days; taxi times are rounded to 15 minutes and
  locations are census-tract or community-area centroids, not points. Analyses work at
  community area and hour for that reason ([governance](governance.md),
  [silver taxi](silver-taxi.md)).
- **One source publishes personal data the platform does not need.** The Urbana arrests
  dataset includes the age, sex, race, employment and home ZIP code of arrested people.
  Those fields are dropped before storage ([governance](governance.md)).
- **Codes outlive the organisation.** Historical crimes carry police districts 13, 21 and
  23, which were retired in 2012. They get a dimension row marked not current, so those
  crimes stay countable, and integrity checks report them as warnings rather than
  errors ([gold locations](gold-locations.md)).
- **Classification fields are not always filled.** Crimes without an FBI code fall back
  to a category from their primary type, and the build reports codes it cannot map
  ([crime types](gold-crime-types.md)).
- **Status is not one field.** A 311 request can be a duplicate by its duplicate flag or
  by a status ending in "- Dup"; statuses are normalised to open, completed, canceled or
  unknown, and unknown ones are counted, not guessed ([silver 311](silver-311.md)).
- **Open requests bias response times.** Averaging only closed requests makes a
  department with a backlog look fast; the analysis counts open requests against the
  target ([311 response](analysis-311-response.md)).
- **Raw taxi records include impossible trips.** Negative amounts, implausible speeds and
  totals that do not add up are flagged with their reason rather than deleted, so
  analyses can exclude or study them ([silver taxi](silver-taxi.md)).
- **Coordinates need checking.** Points outside the city, at (0, 0), or with latitude
  and longitude swapped occur; swapped ones are corrected and the rest set aside with a
  status ([geo cleanup](geo-cleanup.md)).
- **Timestamps are local and naive.** They are kept as Chicago local time, not converted
  to UTC, so hour-of-day analyses mean what a resident would expect
  ([silver crimes](silver-crimes.md)).
- **Correlations across areas are mostly about size.** Larger, busier areas have more of
  everything; the 311-vs-crime analysis reports the within-area correlation and controls
  for size before reading anything into it ([311 vs crime](analysis-311-vs-crime.md)).

## Lessons learned

**Keep the raw data and make every later step a function of it.** Append-only bronze
with a `__latest` view made every layer above it rebuildable: silver and gold can be
dropped and rebuilt, incremental builds can be checked against full ones, and a takedown
is a delete in bronze followed by a rebuild.

**Tests must not depend on the clock or on the last bit of a float.** Two tests passed
on the day they were written and failed later, because a fixed date slid out of a
window measured from today; both now take an explicit "as of" date. A rank correlation
of exactly −1 came out of floating point as −1 on one Python version and a hair above
it on another, which changed a confidence interval from a value to NULL and failed CI on
Python 3.12 only. The fix was to treat |r| = 1 explicitly and test both sides of it.

**Two engines are two semantics.** The PySpark version of `silver.crimes` only matched
DuckDB after handling differences that no documentation lists side by side: Spark
saturates out-of-range integer casts where DuckDB returns NULL, and DuckDB accepts
`1_000` as a number. A parity test over hostile inputs found them; a port without one
would have shipped silently different data.

**Generate the documents that describe the code.** The data dictionary, ERD, KPI
queries, catalog, governance tables and this page's numbers are generated, and CI
fails when they are stale. Hand-written descriptions of a schema drift within days;
generated ones cannot, and writing the generators surfaced real errors, such as a KPI
convention that said unknown locations were excluded when the code showed them.

**Define each number once.** Before the metrics layer, the dashboard and the KPI
document computed the same rates separately. Moving every KPI into one definition
exposed a per-day rate that divided by the days in the period instead of the days in
each month when broken down by month.

**Rates need their denominators stated.** "Percent on time" changes meaning depending
on whether open requests are in the denominator, and "crimes per day" depends on which
days count. Each KPI's definition now names its denominator and the
[reconciliation](kpis.md) between related KPIs is tested.

**Minimise at the door.** Dropping personal fields before storage was simpler and safer
than any later control: nothing downstream, not the schema snapshots, the Parquet export
or the pipeline artifacts, ever holds them.

**Check what an innocent-looking option also does.** The takedown procedure first said
"rebuild with `lakehouse run --full-refresh`", which also re-ingests without a
watermark and could fetch a removed record straight back. Rebuilding silver and gold
from bronze is the right step.

**Small, complete increments.** Each milestone landed with code, tests and docs in one
change, with ruff and the full test suite green before it was pushed. Bugs found by new
tests, such as an empty source mapping that was treated as "use the defaults", were
fixed in the same milestone.

## Limits

- **Sample data only.** No run in this repository has used the full datasets; volumes,
  performance and findings on live data are untested here.
- **One machine, one writer.** DuckDB allows one writing process per database file, so
  ingestion and builds cannot run concurrently.
- **No deletes from sources.** Incremental ingestion does not notice records a source
  removes; the takedown procedure in [governance](governance.md) handles them by hand.
- **Spark covers one table.** Only `silver.crimes` has a PySpark implementation, and it
  is a full rebuild only ([spark](spark.md)).
- **The 72-hour 311 target is this project's convention**, not an official City service
  level.

## What's next

The open roadmap items:

<!-- generated:next -->
- 61. Add CTA ridership dataset (Extensions (ongoing))
- 62. Add weather data (NOAA) and join to crime/taxi facts (Extensions (ongoing))
- 63. Simple forecasting model for daily 311 volume (Extensions (ongoing))
- 64. Performance benchmarks (DuckDB vs pandas vs PySpark) (Extensions (ongoing))
- 65. Apache Iceberg / Delta table format experiment (Extensions (ongoing))
<!-- /generated -->

## Documentation map

Every page under `docs/`:

<!-- generated:docs -->
- [ADR-0001: DuckDB (not Postgres) as the lakehouse engine](adr/0001-duckdb-vs-postgres.md)
- [Architecture decision records](adr/README.md)
- [Alerting](alerting.md)
- [Analysis: 311 response times by department](analysis-311-response.md)
- [Analysis: 311 requests and crime by community area](analysis-311-vs-crime.md)
- [Analysis: crime trends by community area](analysis-crime-trends.md)
- [Analysis: taxi demand by hour and day of the week](analysis-taxi-demand.md)
- [Row-count anomaly detection](anomalies.md)
- [Backfills by date range](backfill.md)
- [Bronze upserts & deduplication](bronze-dedupe.md)
- [Data catalog](catalog.md)
- [Data-quality checks in CI](ci-data-quality.md)
- [Dashboard](dashboard.md)
- [Data dictionary](data-dictionary.md)
- [Data quality: expectations](data-quality.md)
- [Docker](docker.md)
- [Data-quality playbook](dq-playbook.md)
- [HTML data-quality report](dq-report.md)
- [Data-quality results and history](dq-results.md)
- [Freshness checks](freshness.md)
- [Geospatial cleanup](geo-cleanup.md)
- [Gold: aggregate tables](gold-aggregates.md)
- [Gold: crime-type dimension](gold-crime-types.md)
- [Gold: date and time dimensions](gold-dates.md)
- [Gold: fact tables](gold-facts.md)
- [Gold: location dimensions](gold-locations.md)
- [Gold-layer quality checks](gold-quality.md)
- [Data governance: personal data review and retention policy](governance.md)
- [KPI definitions (metric layer)](kpis.md)
- [Logging & run IDs](logging.md)
- [Semantic metrics layer](metrics.md)
- [Orchestration: the pipeline DAG](orchestration.md)
- [Parquet export of bronze](parquet-export.md)
- [Config profiles (dev / prod)](profiles.md)
- [Data profiling](profiling.md)
- [Rate limits & retries](rate-limits.md)
- [Reference data (seeds)](reference-data.md)
- [Referential integrity: silver → reference data](referential-integrity.md)
- [Pipeline run history and duration metrics](run-history.md)
- [`lakehouse run`: the whole pipeline](run.md)
- [Runbook: operating the pipeline](runbook.md)
- [SCD Type 2: history of slowly changing data](scd2.md)
- [Scheduled pipeline (GitHub Actions)](scheduled-pipeline.md)
- [Schema-drift detection](schema-drift.md)
- [Schema snapshots](schema-snapshots.md)
- [Severity levels and fail-fast](severity.md)
- [Silver: `silver.service_requests` (311)](silver-311.md)
- [Silver: `silver.crimes`](silver-crimes.md)
- [Silver transform framework](silver-framework.md)
- [Incremental silver builds](silver-incremental.md)
- [Silver: `silver.taxi_trips`](silver-taxi.md)
- [Data sources](sources.md)
- [Scale-out path: silver on PySpark](spark.md)
- [Gold star schema](star-schema.md)
- [Ingestion metrics: `lakehouse status`](status.md)
- [Testing](testing.md)
<!-- /generated -->
