# Changelog

## 2026-12-31 — Milestone 58: Data catalog page generated from table metadata
- New `lakehouse.catalog` and generated `docs/catalog.md`: all 38 tables and views
  (425 columns) of every layer, with description, grain, origin, the tables each is
  built from and feeds, foreign keys, data-quality check count, KPIs and doc page, plus
  a Mermaid lineage diagram from the sources to gold.
- Shape comes from building the lakehouse from the fixtures in memory; lineage is
  recorded from the SQL the reference, silver and gold builders run (and view
  definitions); grain from each table's `unique` expectation; KPIs from the metrics
  layer.
- Descriptions are complete by construction: silver columns from the data dictionary,
  gold columns copied from silver keep the silver text, the rest from a glossary in
  `lakehouse.catalog`. A missing description, or one for a table or column that no
  longer exists, fails the build.
- `lakehouse docs catalog [--check]` (checked in CI) and `lakehouse catalog [TABLE]
  [--db] [--layer] [--json] [--comment]`: the catalog of a live database with row
  counts, tables not built yet and tables not catalogued; `--comment` writes the
  descriptions as DuckDB table and column comments.
- `docs/kpis.md`: corrected the unknown-member convention (location key 0, others -1;
  unknowns appear as an `Unknown` member in breakdowns, as the metrics layer does).
- Tests: `tests/test_catalog.py`.

## 2026-12-30 — Milestone 57: Semantic metrics module
- New `lakehouse.metrics`: the 18 KPIs of `docs/kpis.md` defined once each, as a base
  query (one row per grain, a `day` column, named dimensions) and one aggregate value
  expression. SQL for any period and breakdown is generated from that definition;
  `query`, `value`, `available` and `format_value` (display rounding, half away from
  zero) for Python callers
- New `lakehouse metrics [ID ...] [--by DIM]... [--from DATE] [--to DATE] [--json]
  [--sql] [--list]`; without ids it shows every metric that supports the options given
- Dimensions per fact: month, community area, crime category and type; department,
  request type; hour, company, payment type, pickup area; pipeline and trigger; check
  type and target
- Per-day metrics divide by calendar days (quiet days included): the period when given,
  else first to last row; broken down by month, each month by its own days in that range
- `docs/kpis.md`: the index and all 18 reference queries are now generated
  (`lakehouse docs kpis`, checked in CI with `--check`); the existing KPI tests pass
  unchanged on the generated queries
- The dashboard's headline tiles come from the metrics layer: crimes and crimes per day,
  311 requests (non-duplicate) with open requests and the on-time rate, taxi trips with
  trips per day and the median fare
- Tests (`tests/test_metrics.py`): definitions match the document, every metric by every
  dimension, counts add up across members, periods, hand-built per-day cases (quiet
  days, months clipped to the period), display rounding, the generated document and its
  staleness check, the dashboard tiles, and the CLI including its errors

## 2026-12-29 — Milestone 56: KPI definitions document (metric layer)
- New `docs/kpis.md`: 18 KPIs across crime, 311, taxi and operations, each with an
  id, the question it answers, definition, formula, unit, source, grain, dimensions,
  good direction, caveats, what it reconciles with, and a reference SQL query
- Shared conventions: rates are ratios of sums recomputed per period, rounding only for
  display, unknown dimension members count in totals, 311 duplicates and taxi outliers
  excluded where they would distort, analysis time is the newest timestamp in the data
- Names the two 311 service rates apart: `sr_on_time_pct` (headline: open requests past
  the 72-hour target count as missed) and `sr_resolved_on_time_pct` (the `sla_pct` of
  `gold.agg_311_sla_by_department`, resolved requests only, kept for compatibility)
- A procedure for changing a KPI without silently breaking comparisons with old reports
- Tests (`tests/test_kpis.py`): every entry complete and in the index; every table,
  column and notebook column named exists; every reference query runs and returns one
  value; values reconcile with the notebooks and gold aggregates on the fixture
  lakehouse; hand-built rows with known answers for the 311 rates (overdue open, too
  young, canceled, duplicate), taxi fares and tips (cash and outliers), crimes per
  day, the 30-run pipeline window and the latest-result data-quality rate
- Fix: `test_page_shows_the_pipeline_run_and_checks` (dashboard) recorded a run at a
  fixed time and expected it to be newer than the fixture run, which is stamped with the
  real time; it failed from the day after it was written. The run is now dated a day
  after the current time

## 2026-12-28 — Milestone 55: Static HTML dashboard
- New `lakehouse dashboard [--db] [--out] [--title]` (`lakehouse.dashboard`): one
  self-contained HTML page (inline CSS and SVG, no JavaScript, no external assets), light
  and dark via `prefers-color-scheme`. Static HTML rather than Streamlit: nothing to host,
  no new dependency, and it can be published as a CI artifact (`docs/dashboard.md`)
- Tiles for crimes, 311 requests and taxi trips, the last pipeline run
  (`ops.pipeline_runs`) and the latest data-quality status (`quality.results`); status
  tiles carry an icon and a word, not colour alone
- Charts: crimes per month with partial months drawn as outlines; 311 share within the
  target per department, with and without open requests; taxi trips per day as an
  hour-by-weekday heatmap; share of the day's trips by hour; the 311-vs-crime
  correlations. Every mark has a tooltip and every chart a table view
- All figures come from the analysis notebooks, so the dashboard and the reports agree;
  the database is opened read-only, and a section whose gold tables are missing is shown
  as unavailable instead of failing the page
- The scheduled pipeline builds `dashboard.html` and adds it to the `pipeline-run`
  artifact
- Fix: the 311-vs-crime 95% interval of a perfect correlation (|r| = 1) is now the point
  itself. A rank correlation of exactly -1 could come out of floating point as -1 or just
  above it, so the interval was NULL on one machine and -1 on another, failing CI on
  Python 3.12 (`test_ipynb_code_gives_the_same_rows`). The interval no longer depends on
  that rounding; tests cover both sides of +-1
- Tests: `tests/test_dashboard.py` (chart helpers, figures equal to the notebooks,
  self-contained and escaped HTML, empty database, status tiles, CLI)

## 2026-12-27 — Milestone 54: Correlation: 311 requests vs crime by area
- New analysis notebook `311-vs-crime` (`lakehouse.analysis.requests_vs_crime`): crimes
  from `gold.agg_daily_crime_by_community_area` against non-duplicate 311 requests per
  community area, over the period both datasets share
- Across areas: Pearson, Pearson on log counts, and average-rank Spearman with a Fisher
  95% interval; Spearman for violent and property crime, and per request type
- Within areas: correlation of a two-way demeaned panel (area and month effects removed)
  over complete months, so area size and short months do not count as a link
- `lakehouse analysis 311-vs-crime [--min-areas] [--top] [--min-requests]`; generated
  `notebooks/311_vs_crime_by_community_area.ipynb` (checked in CI); the scheduled
  pipeline adds `311-vs-crime.md` to its artifact
- Docs: `docs/analysis-311-vs-crime.md`; tests in `tests/test_analysis_311_vs_crime.py`
  against a pure-Python reference on synthetic areas, plus the no-overlap case on the
  fixtures
- Fix: `quality.results.pass_rate_by_day` takes an `as_of` date, and the HTML report
  passes its own `now`. A report rendered for a past date showed only the days within
  the window before **today**, and `test_sparkline_marks_low_days` started failing once
  its fixed November dates fell out of that window

## 2026-12-26 — Milestone 53: Taxi demand patterns by hour/day
- New analysis notebook `taxi-demand` (`lakehouse.analysis.taxi_demand`) over
  `gold.fact_taxi_trips` with the date, time and location dimensions:
  - coverage;
  - average trips per weekday, with an index;
  - hourly curves for working days and for weekends and holidays;
  - an hour-by-weekday grid;
  - the peak slots of the week;
  - clean-trip characteristics per period of the day;
  - pickup areas by time of day
- Averages are per calendar day, with days without trips counted, so months with five
  of a weekday do not inflate it. Observed holidays are grouped with weekends.
  Speeds and tip rates are recomputed from totals, and tips use card and mobile
  payments only
- `lakehouse analysis taxi-demand [--top] [--min-trips]`; generated
  `notebooks/taxi_demand_by_hour_and_day.ipynb` (checked in CI); the scheduled pipeline
  adds `taxi-demand.md` to its artifact
- Docs: `docs/analysis-taxi-demand.md`; tests in `tests/test_analysis_taxi_demand.py`
  against a pure-Python reference on a synthetic July 2025

## 2026-12-25 — Milestone 52: 311 response-time analysis by department
- New analysis notebook `311-response` (`lakehouse.analysis.service_response`) over
  `gold.fact_service_requests`:
  - coverage;
  - per-department completion times (median, p90, mean);
  - the open backlog by age;
  - month-by-month figures;
  - the slowest request types
- Open requests count against the target: `sla_pct` uses only requests old enough to
  be judged and counts those still open as missed. `naive_sla_pct` (completed only) is
  shown beside it. Duplicates and cancellations are left out of response measures
- `lakehouse analysis 311-response [--sla-hours] [--min-requests] [--top]`; options of
  another notebook are now rejected
- Generated `notebooks/311_response_by_department.ipynb` (checked in CI); the scheduled
  pipeline adds `311-response.md` to its artifact
- Docs: `docs/analysis-311-response.md`; tests in `tests/test_analysis_311_response.py`
  against a pure-Python reference on synthetic requests

## 2026-12-24 — Milestone 51: SQL analysis notebook: crime trends by community area
- New `lakehouse.analysis` package: a small SQL-notebook framework (Markdown and SQL
  cells, validated integer parameters, required tables). One definition gives a
  Markdown report, JSON results and a Jupyter notebook (nbformat 4.5)
- Crime-trends notebook over `gold.agg_daily_crime_by_community_area`:
  - coverage;
  - citywide months, with zeros filled in and changes only between complete months;
  - busiest areas in a trailing window, with recomputed shares and rates;
  - rising and falling areas, last window against the previous one, called a change
    only when `|z| >= 2` under a Poisson model, with a coverage flag;
  - per-area monthly least-squares trend with slope % of the mean and `r2`
- New `lakehouse analysis crime-trends [--db] [--out] [--json] [--no-sql] [--window-days]
  [--min-crimes] [--top] [--min-months] [--ipynb PATH [--check]]`
- Generated `notebooks/crime_trends_by_community_area.ipynb`; CI checks it is up to date
- The scheduled pipeline adds `crime-trends.md` to its artifact
- Docs: `docs/analysis-crime-trends.md`, `notebooks/README.md`; tests in
  `tests/test_analysis_crime_trends.py`: every cell against a pure-Python reference on
  synthetic data with known trends, and the exported notebook's code run to give the
  same rows

## 2026-12-23 — Milestone 50: Docs: runbook
- New `docs/runbook.md`: operating the pipeline day to day and responding to failures.
  It has a quick-reference table (symptom → first command → section), the pipeline steps
  and what each step status means, a daily routine, and procedures for: failed runs and
  partial re-runs (`--select`, `--with-upstream`), failed ingestion (by error type), rate
  limits, schema drift by severity, data-quality failures, stale data, missing history
  (backfill), slow runs, the scheduled workflow, and alerts that do not arrive. It also
  covers offline reproduction and an escalation checklist
- Linked from README.md and the data-quality playbook
- New `tests/test_runbook.py` keeps the runbook in sync with the code: every pipeline
  step, step status and alert kind is covered, quick-reference commands parse, and
  in-page links point at real sections (commands in code blocks and links are already
  checked by the doc tests)

## 2026-12-22 — Milestone 49: PySpark implementation of a silver transform (scale-out path)
- New optional `lakehouse.spark` package (`pip install -e ".[spark]"`, PySpark 4, Java
  17+): `silver.crimes` built on Spark from the bronze Parquet export, from the same
  declarative column spec as the DuckDB build (`lakehouse.spark.typing` translates
  every column kind)
- Same semantics as DuckDB: latest version per key in bronze's order, `try_cast`
  everywhere, BIGINT range check and `1_000` digit separators like DuckDB, naive
  `timestamp_ntz` timestamps, identical column order and cast-failure counts
- New `lakehouse spark crimes --export DIR [--out DIR] [--compare-db DB]`: writes
  Parquet and, with `--compare-db`, checks it row by row against DuckDB's typing of the
  same bronze (exit 1 on any difference)
- New CI job `spark` (Java 21): the Spark tests with `LAKEHOUSE_REQUIRE_SPARK=1` (no
  silent skips) and the CLI parity check on the fixtures
- Docs: `docs/spark.md`; tests in `tests/test_spark_silver.py` (parity on fixtures and
  hostile values, kinds, latest-version rules) and `tests/test_spark_compare.py`

## 2026-12-21 — Milestone 48: config profiles (dev / prod)
- New `config/profiles.yaml` with `dev` (offline fixtures, `data/dev.duckdb`, small
  caps, quick retries), `prod` (live APIs, DQ gate, JSON logs, larger caps, standard
  retries) and `ci` (extends `dev`, plus the DQ gate and GitHub annotations)
- Select with `lakehouse --profile NAME` or `LAKEHOUSE_PROFILE`; a profile sets global
  logging, the sources file, option defaults for every command (`defaults`) and per
  command (`commands`), with `extends` inheritance; options on the command line always
  win, and without a profile nothing changes
- Profiles are validated against the real parser before anything runs (unknown
  commands/options, choices, types, cycles); secrets such as `alert_webhook` are
  refused in the file
- New `lakehouse profiles [NAME] [--json]` lists profiles or shows the effective
  defaults per command; `LAKEHOUSE_PROFILES` points at another file
- The compose `pipeline` service now runs `lakehouse --profile prod run`
- Docs: `docs/profiles.md`; tests in `tests/test_profiles.py`

## 2026-12-20 — Milestone 47: Dockerfile + docker-compose
- `Dockerfile`: `python:3.12-slim`, the CLI as entrypoint (default `run --fixtures`),
  editable install from `/app` with `config/`, `seeds/` and `tests/fixtures/` copied
  alongside, non-root `lakehouse` user, `/app/data` volume; `.dockerignore` keeps the
  context to what the image needs
- `docker-compose.yml`: `docker compose up` runs the offline demo, records the gold
  checks and writes the HTML report into the `lakehouse-data` volume; `pipeline`
  (profile `live`) runs against the Socrata APIs; `lakehouse` (profile `cli`) runs any
  command; `SOCRATA_APP_TOKEN` and the alert variables pass through from the environment
- New CI job `docker`: validates the compose file, builds the image, runs the offline
  pipeline and the compose demo in it and checks the report
- Docs: `docs/docker.md`, README; static tests in `tests/test_docker.py`

## 2026-12-19 — Milestone 46: alerting hooks (failed run / DQ failure)
- New `lakehouse.alerts`: `pipeline_failed` alerts for failed `lakehouse run`s (failed,
  blocked and not-run steps with their errors), `dq_failure` alerts when the gold checks
  or the silver DQ gate fail, and `dq_failure` / `dq_warning` alerts from `lakehouse dq`
  (with `--baseline`, only new findings alert)
- Sinks: the log (always), `--alert-file` (JSON lines), `--alert-webhook` /
  `$LAKEHOUSE_ALERT_WEBHOOK` (JSON or Slack-compatible `{"text": ...}` with
  `--alert-format` / `$LAKEHOUSE_ALERT_FORMAT`) and `--alert-github` (workflow
  annotations); `--no-alerts` turns them off
- A failing sink is logged and recorded but never changes the exit code; webhook URLs
  are kept out of logs, errors and history; a bad webhook URL fails before the run
- Sent alerts and their deliveries are stored in `ops.alerts`
- The scheduled workflow emits annotations on failure and posts to the optional
  `LAKEHOUSE_ALERT_WEBHOOK` repository secret
- Docs: `docs/alerting.md`; tests in `tests/test_alerts.py` (fake HTTP session)

## 2026-12-18 — Milestone 45: pipeline run history + duration metrics
- Every `lakehouse run` (and `lakehouse backfill --build`) is recorded in
  `ops.pipeline_runs` (status, timings, step counts, trigger, parameters) and
  `ops.pipeline_step_runs` (status, attempts, timings, error per step); re-recording
  a run id replaces it, and a recording error never changes the run's result
- `DagRun` now carries the pipeline name and UTC `started_at` / `finished_at`
- New `lakehouse runs`: recent runs (`--limit`, `--failed`, `--pipeline`), the steps of
  one run (`--run-id`) and `--stats`: success rate and median / p95 / max durations
  per run and per step over the last `--last` runs (successful executions only), with
  steps flagged `SLOW` when the latest duration exceeds `--slow-factor` x the median
- `lakehouse run --trigger LABEL` (default `cli`) and `--no-record`; the scheduled
  workflow labels its runs with the GitHub event (`schedule` / `workflow_dispatch`)
- Docs: `docs/run-history.md`; tests in `tests/test_run_history.py`

## 2026-12-17 — Milestone 44: backfill command with date ranges
- New `lakehouse backfill --start YYYY-MM-DD --end YYYY-MM-DD` reloads a date range
  into bronze, one window per query: `--chunk day|week|month` (calendar months by
  default), half-open windows that never overlap or leave gaps
- Filters on the new per-source `event_column` (`--by event`, default: crime date,
  311 creation, trip start, arrest date) or the incremental column (`--by updated`);
  `SocrataClient.fetch(where=...)` ANDs the window with any `since` filter
- Backfilled runs are logged without a watermark (`BronzeStore.write(record_watermark=
  False)`), so reloading old data never makes the next incremental run skip records
- Every window is recorded in `bronze._backfill_log`; windows that already succeeded
  are skipped on re-runs (`--force` reloads), failed windows are retried by the next
  backfill, `--fail-fast` stops at the first failure; windows that hit the per-window
  `--max-records` cap are reported as truncated
- `--plan`, `--history`, `--json`, `--fixtures` (offline, filters the sample files) and
  `--build` (then silver, gold and the gold checks; skipped when a window failed);
  exit code 1 if any window failed
- Docs: `docs/backfill.md`, `docs/sources.md`; tests in `tests/test_backfill.py`
  (windows, filters, watermark safety, resume, failures, CLI end to end)

## 2026-12-16 — Milestone 43: scheduled GitHub Actions pipeline on sample data
- New workflow `.github/workflows/pipeline.yml`: daily at 06:17 UTC and on demand
  (with an optional full refresh), it runs `lakehouse run --fixtures --dq-gate`, records
  the gold checks and builds the HTML data-quality report
- The run's step table goes to the GitHub job summary, and `run.json`, the DQ report
  and the DuckDB file are uploaded as the `pipeline-run` artifact even when it fails
- Read-only permissions, one run at a time, 20-minute timeout; run ids
  `gh-<run id>-<attempt>` are stamped on the bronze rows
- `lakehouse run --json-out PATH` writes the step results to a file;
  `--summary PATH` appends a Markdown table of the steps
- Docs: `docs/scheduled-pipeline.md`; tests in `tests/test_scheduled_pipeline.py`
  (triggers, permissions, every `lakehouse` command in the workflow parses, and the
  workflow's commands run end to end); the workflow also passes actionlint

## 2026-12-15 — Milestone 42: `lakehouse run` — full pipeline execution
- New `lakehouse run`: one ingest step per source, then silver (with reference seeds),
  gold and the gold checks, run as a DAG (`lakehouse.orchestration.pipeline`) under one
  run id that is stamped on the bronze rows it ingests
- `--fixtures` runs the whole pipeline offline from the sample files; `--sources`,
  `--select` / `--with-upstream`, `--no-gold`, `--no-checks`, `--full-refresh`,
  `--dq-gate`, `--fail-fast`, `--plan` and `--json`
- Each source is retried as a whole on network errors (`--ingest-retries`, default 3;
  `--retry-delay`, default 60 s, doubling); a source that still fails blocks silver,
  gold and the checks while the other sources finish ingesting
- Exit code 1 if ingestion, any silver transform or an error-severity gold check fails
- Docs: `docs/run.md`; tests in `tests/test_run_pipeline.py` (fake API client, fake
  sleep, fixture runs end to end)

## 2026-12-14 — Milestone 41: DAG model for pipeline steps (dependencies, retries)
- New `lakehouse.orchestration` package: `Dag` of named `Step`s with `depends_on` and a
  `RetryPolicy` (attempts, exponential backoff with a cap, retryable exception types)
- Deterministic plans (dependencies first, alphabetical among ready steps), generations
  (`levels()`), selection with upstream/downstream, cycle and unknown-dependency checks,
  and a Mermaid flowchart (`to_mermaid()`)
- Runs report each step as `success`, `failed`, `skipped`, `upstream_failed` or
  `not_run` (`fail_fast`), with attempts, per-attempt errors, timings and results;
  failures block only their dependents, and missing inputs skip without retrying
- Steps receive a `RunContext` (run id, parameters, upstream results); the run id is
  bound for logging, and retries are logged as warnings
- Docs: `docs/orchestration.md`; tests in `tests/test_orchestration_dag.py`, including
  a DAG driving the real fixtures → silver → gold → gold-checks layers

## 2026-12-13 — Milestone 40: star-schema ERD (Mermaid), Phase 4 complete
- New `docs/star-schema.md`: Mermaid ER diagrams of the gold layer, with an overview of
  every table's keys and one diagram per fact, aggregate and snowflaked dimension
  showing all its columns and the dimensions it joins
- Generated, not hand-drawn (`lakehouse.gold.erd`): columns and types come from building
  gold from the fixtures in memory, relationships from the gold `references` checks
  and primary keys from each table's `unique` (grain) check, so the diagram matches
  what `lakehouse dq --gold` verifies
- CLI `lakehouse docs erd` (and `--check`); CI fails if the committed ERD is stale
- All seven diagrams were rendered with Mermaid 11 to confirm the syntax; tests check
  each diagram line against the ERD grammar used
- Tests in `tests/test_star_schema.py`

## 2026-12-12 — Milestone 39: gold-layer tests (grain, uniqueness, reconciliation)
- New `reconciles` expectation: a table-level figure (`count(*)`, `sum(x)`) must equal
  the same figure on another table, or a constant, within a tolerance; skipped when the
  other table is missing
- New gold suites (`lakehouse.quality.gold_suites.GOLD_SUITES`) for every gold table:
  grain columns unique and not NULL, every dimension key present in its dimension,
  exactly one unknown member per dimension, 0/1 count columns, and reconciliation of
  facts to silver (rows, IDs, arrests, open requests, resolution hours, fares, miles,
  outliers) and of aggregates to their facts
- `lakehouse dq --gold` runs them (and `lakehouse dq gold.<table>` runs one); plain
  `lakehouse dq` and the silver DQ gate are unchanged
- CI `data-quality` job now builds gold and runs the gold checks
- `agg_311_sla_by_department.total_resolution_hours` is no longer rounded, so it adds
  up exactly when re-aggregated
- Docs: `docs/gold-quality.md`; tests in `tests/test_gold_quality.py`

## 2026-12-11 — Milestone 38: 311 SLA performance by department
- New `gold.agg_311_sla_by_department` (`lakehouse.gold.aggregates`): one row per
  creation month and owner department with request counts by status, resolved
  requests, requests resolved within 72 hours, `sla_pct`, and average, median, p90 and
  max resolution hours
- SLA % and resolution statistics use resolved requests only (NULL when none), with
  additive columns (`resolved_within_sla`, `resolved_requests`,
  `total_resolution_hours`) for rolling months up correctly
- Aggregate builds share one helper that checks every fact row is counted exactly once
- `build_all` builds it after `fact_service_requests`; included in
  `lakehouse gold aggregates`
- Docs: 311 section in `docs/gold-aggregates.md`; tests in `tests/test_gold_aggregates.py`

## 2026-12-10 — Milestone 37: daily crime by community area
- New `gold.agg_daily_crime_by_community_area` (`lakehouse.gold.aggregates`): one row
  per day and community area with crimes, arrests, domestic crimes, counts per
  crime-type category, FBI index crimes, the row's arrest rate and a trailing 7-day
  crime count
- The build checks that every fact row is counted exactly once and rolls back if not;
  crimes without a date or area stay on the unknown members
- `build_all` builds it after `fact_crime_incidents`; CLI `lakehouse gold aggregates`
- Docs: `docs/gold-aggregates.md`; tests in `tests/test_gold_aggregates.py`

## 2026-12-09 — Milestone 36: fact_taxi_trips
- New `gold.fact_taxi_trips` (`lakehouse.gold.facts`): one row per trip from
  `silver.taxi_trips`, with pickup and dropoff as two roles of `dim_date`, `dim_time`
  and `dim_location` (community area only)
- Additive measures: `trip_count`, `trip_seconds`, `duration_minutes`, `trip_miles`,
  `fare`, `tips`, `tolls`, `extras`, `trip_total`, `tipped_count`, `same_area_count`,
  `outlier_count` and `clean_trip_count`; outliers are kept and flagged, not dropped
- Works whether or not silver geo cleanup has run
- `build_all` builds it after dates and locations; CLI `lakehouse gold taxi`
- Docs: taxi section in `docs/gold-facts.md`; tests in `tests/test_gold_taxi_trips.py`

## 2026-12-08 — Milestone 35: fact_service_requests (311) with resolution time
- New `gold.fact_service_requests` (`lakehouse.gold.facts`): one row per 311 request from
  `silver.service_requests` with `created_date_key`, `created_time_key`, `location_key`
  and `closed_date_key` (a second role of `dim_date`; -1 while the request is open)
- Measures: `resolution_hours`, `request_count`, `open_count`, `completed_count`,
  `canceled_count`, `duplicate_count`, `resolved_count` (the denominator for average
  resolution time) and `resolved_within_sla_count` (resolved in at most 72 hours)
- Fact builds share one helper (`_build_fact`): input checks, one transaction, keys
  missing from their dimension moved to the unknown member and counted
- `build_all` builds the 311 fact after dates and locations; CLI `lakehouse gold requests`
- Docs: 311 section in `docs/gold-facts.md`; tests in `tests/test_gold_service_requests.py`

## 2026-12-07 — Milestone 34: fact_crime_incidents
- New `gold.fact_crime_incidents` (`lakehouse.gold.facts`): one row per crime from
  `silver.crimes` with `date_key`, `time_key`, `location_key` and `crime_type_key`
  computed by the shared key helpers, additive `incident_count` / `arrest_count` /
  `domestic_count`, crime detail and lineage
- Keys not present in their dimension are moved to the unknown member and counted, so
  inner joins to every dimension keep every crime (tested)
- New `lakehouse.gold.build.build_all`: dates → locations → crime types → facts, skipping
  steps with missing inputs and their dependents
- CLI: `lakehouse gold crimes` and `lakehouse gold all`
- Docs: `docs/gold-facts.md`; tests in `tests/test_gold_facts.py`

## 2026-12-06 — Milestone 33: crime-type dimension
- New `gold.dim_crime_type` (`lakehouse.gold.crime_types`): one row per (IUCR, primary
  type, description) combination in `silver.crimes` plus an unknown member, with a
  deterministic MD5-derived `crime_type_key` (`crime_type_key_sql`)
- Most frequent FBI code per combination (normalised, e.g. `6` → `06`), FBI description,
  UCR part, `is_index_crime` and a `violent` / `property` / `other` category from the 26
  CPD FBI codes; falls back to unambiguous primary types (never ASSAULT/BATTERY) and
  records `category_source`; reports unknown FBI codes and combinations without one
- CLI: `lakehouse gold crime-types`
- Docs: `docs/gold-crime-types.md`; tests in `tests/test_gold_crime_types.py`

## 2026-12-05 — Milestone 32: location dimension (community area, district, ward)
- New `lakehouse.gold.locations`: `gold.dim_community_area` (77 areas),
  `gold.dim_police_district` (current districts plus any other district found in silver,
  flagged `is_current = FALSE`) and `gold.dim_ward` (1–50), each with an unknown member
- `gold.dim_location`: one row per (area, district, ward) combination occurring in
  crimes, 311 and taxi pickup/dropoff, with names and keys into the single-geography
  dimensions; computed `location_key = area*10000 + district*100 + ward` (invalid or
  unknown parts → 0) via `location_key_sql`, so every silver row joins
- CLI: `lakehouse gold locations`
- Docs: `docs/gold-locations.md`; tests in `tests/test_gold_locations.py`

## 2026-12-04 — Milestone 31: date & time dimensions
- New `lakehouse.gold` package. `gold.dim_date`: one row per day (default
  2001-01-01 to the end of next year) with `YYYYMMDD` keys, calendar and ISO attributes,
  period starts, weekend and working-day flags, and US federal holidays on their actual
  and observed dates
- `gold.dim_time`: one row per minute (`HHMM` keys) with 12-hour clock, quarter-hour
  bucket, period of day, business-hours and overnight flags
- Unknown members (`-1`) and `date_key_sql` / `time_key_sql` helpers so every fact row
  joins, even with a missing timestamp
- New `lakehouse.gold.holidays`: rule-based federal holidays (MLK Day from 1986,
  Juneteenth from 2021) and the weekend-observance rule
- CLI: `lakehouse gold dates [--start] [--end]`
- Docs: `docs/gold-dates.md`; tests in `tests/test_gold_dates.py`

## 2026-12-03 — Milestone 30: data-quality playbook (Phase 3 complete)
- New `docs/dq-playbook.md`: daily routine, triage by severity and streak, runbooks per
  check (keys, ranges/accepted values, referential integrity, ingestion and data
  freshness, row-count anomalies, a stopped DQ gate, a failing CI baseline), how to change
  thresholds and add checks, and a "where to look" command index
- New `tests/test_doc_commands.py`: every `lakehouse ...` command in a `bash` block of the
  README or any doc must parse with the real CLI (111 commands today)
- `lakehouse.cli.build_parser()` split out of `main()` so the parser can be reused

## 2026-12-02 — Milestone 29: DQ checks in CI on fixture data
- New `lakehouse.fixtures` and `lakehouse fixtures [--dir] [--no-seed]`: write every
  offline fixture into bronze through the normal write path and load the seeds
- New `lakehouse.quality.baseline`: snapshot of expected non-passing results; `compare()`
  reports **new** findings (worse than the baseline) and **resolved** ones (stale
  baseline); `lakehouse dq --baseline PATH` / `--write-baseline PATH`
- Committed `tests/fixtures/dq_baseline.json` (the taxi fixture's deliberate negative
  fare warning)
- New CI job `data-quality`: fixtures → `silver --dq-gate` → `dq --baseline` → HTML
  report uploaded as the `dq-report` artifact
- Fix found by the new tests: an empty `sources` mapping was treated as "use defaults"
- Docs: `docs/ci-data-quality.md`; tests in `tests/test_ci_data_quality.py`

## 2026-12-01 — Milestone 28: referential integrity checks silver → reference data
- New `References` expectation (`references(table, col, ref_table, ref_col)`): counts and
  samples orphan values; NULL-safe against NULL keys in the reference; skipped (not
  failed) when the reference table has not been seeded; expectation results gain
  `skipped` / `note`
- Suites check community areas (crimes, 311, taxi pickup/dropoff) against
  `reference.community_areas` as **error**, and police districts (crimes, 311) against
  `reference.police_districts` as **warn**, since retired districts appear in history
- `lakehouse dq` reports skipped checks; the M21 test that plants an out-of-range
  community area now also expects the new integrity failure
- Docs: `docs/referential-integrity.md`; tests in `tests/test_referential_integrity.py`

## 2026-11-30 — Milestone 27: data profiling command (`lakehouse profile <table>`)
- New `lakehouse.quality.profile`: one-pass column profiles for any table — nulls,
  distinct values; min/max/mean/std/quartiles/zeros/negatives for numbers; ranges for
  dates and timestamps; length stats and empty strings for text; true/false counts;
  JSON and list columns handled; top-N most frequent values per column
- Reproducible reservoir sampling (`--sample N`), column filter, `--top`, `--json`;
  table names resolved via `information_schema` (bare names when unambiguous)
- `docs/data-quality.md` suite table now marks warn-severity expectations
- Docs: `docs/profiling.md`; tests in `tests/test_profile.py`

## 2026-11-29 — Milestone 26: fail-fast vs warn severity levels
- Expectations take `severity="error"|"warn"`; results expose `status`
  (pass / warn / fail) and suites `errors` / `warnings`; tolerant (`mostly`) checks in the
  repository suites are now `warn`, keys, statuses and reference data `error` (enforced
  by a test)
- Anomalies can be recorded as warnings (`from_anomalies(severity=)`,
  `lakehouse anomalies --severity warn`); `lakehouse checks run` treats them as warnings
  by default (`--anomaly-severity`)
- New `lakehouse.quality.gate`: `run_gated()` (freshness → expectations → anomalies) with
  `--fail-fast` stopping at the first error-severity failure; `DataQualityError` and
  `gate_table()`
- `lakehouse silver --dq-gate` runs each table's suite after its build; errors fail the
  step and skip its dependents; warnings don't
- `--fail-on warn|error` on `lakehouse dq` and `lakehouse checks run`
- Docs: `docs/severity.md`; tests in `tests/test_severity.py`

## 2026-11-28 — Milestone 25: HTML data-quality report generator
- New `lakehouse.quality.report`: self-contained HTML (inline CSS and SVG, no JavaScript,
  light/dark aware) built from `quality.results`: summary cards, a "needs attention"
  table with streaks, last pass and plain-language details, a 30-day pass-rate chart,
  per-target counts, all checks and recent check runs
- Every data-derived value is HTML-escaped; tests check escaping and balanced markup
- CLI: `lakehouse checks report [--out PATH]` (default `data/reports/dq-report.html`)
- Docs: `docs/dq-report.md`; tests in `tests/test_dq_report.py`

## 2026-11-27 — Milestone 24: data-quality results table + history
- New `lakehouse.quality.results`: `quality.results` (one row per check result, all
  families, normalised to pass / warn / fail / skipped, with observed value and full
  JSON details) and `quality.check_runs`; transactional `record()`
- History queries: `latest()` with failure streaks and last-pass time, filtered
  `history()`, `runs()` and `pass_rate_by_day()`
- CLI: `--record` on `lakehouse dq`, `freshness` and `anomalies`; new
  `lakehouse checks run|latest|history|runs|trend`
- Docs: `docs/dq-results.md`; tests in `tests/test_dq_results.py`

## 2026-11-26 — Milestone 23: row-count anomaly detection (z-score on daily volumes)
- New `lakehouse.quality.anomalies`: z-score of a day's count against a trailing window
  that excludes the day itself, missing days counted as 0, high/low anomalies,
  `insufficient_history`, flat-baseline handling and an optional same-weekday
  (seasonal) baseline
- Series: `ingestion:<source>` (records ingested per day) and `events:<silver table>`
  (crimes by occurrence, 311 by creation, taxi trips by start date)
- CLI: `lakehouse anomalies [SERIES...] [--days N] [--window W] [--threshold Z]
  [--seasonal] [--json]`, exit status 1 on any anomaly
- Docs: `docs/anomalies.md`; tests in `tests/test_anomalies.py`

## 2026-11-25 — Milestone 22: freshness checks per source
- New `lakehouse.quality.freshness`: per source an **ingestion** check (time since the
  last run) and an optional **data** check (age of the newest record, from the watermark),
  each graded ok / warn / error; never-ingested sources and unparseable watermarks are errors
- `FreshnessPolicy` in `SourceConfig`, set per source under `freshness:` in
  `config/sources.yaml` (validated on load); data checks for crimes (240/480 h) and 311
  (48/120 h), ingestion-only for the historical taxi and Urbana datasets
- CLI: `lakehouse freshness [SOURCE...] [--fail-on warn|error] [--json]`
- Docs: `docs/freshness.md`; tests in `tests/test_freshness.py`

## 2026-11-24 — Milestone 21: expectation framework (not-null, unique, range, accepted values)
- New `lakehouse.quality.expectations`: `NotNull`, `Unique` (multi-column), `InRange`
  (numbers, dates, timestamps; either bound optional) and `AcceptedValues`, each compiled
  to one parameterised SQL query; failing-row counts, failing share, sample of offending
  values, `mostly` tolerance; SQL errors are recorded as failures
- New `lakehouse.quality.suites`: suites for the three silver tables and both reference
  tables; missing tables are skipped
- CLI: `lakehouse dq [TABLE...] [--json]`, exit status 1 on any failure
- Docs: `docs/data-quality.md`; tests in `tests/test_expectations.py`

## 2026-11-23 — Milestone 20: data dictionary for silver tables (Phase 2 complete)
- New `docs/data-dictionary.md`, generated by `lakehouse.silver.dictionary`: every column
  of `silver.crimes`, `silver.service_requests` and `silver.taxi_trips` with its real
  type (read from empty builds incl. geo columns), origin (raw field + kind, derived,
  lineage, geo) and description; grain and quality checks per table; reference tables
- Descriptions added for derived (`DERIVED_DESCRIPTIONS`), lineage
  (`LINEAGE_DESCRIPTIONS`) and geo (`GEO_COLUMN_DESCRIPTIONS`) columns, plus a `GRAIN`
  per table; an undocumented column is an error
- CLI: `lakehouse docs dictionary [--out PATH] [--check]`; CI and a test fail when the
  committed dictionary is stale
- Tests in `tests/test_data_dictionary.py`

## 2026-11-22 — Milestone 19: unit tests for every silver transform
- New `tests/test_silver_contracts.py`: one `TableCase` per silver table and contract
  tests run against all of them (schema and types, column-spec hygiene, one row per key
  across bronze versions, empty/missing/sparse/garbage input, idempotence,
  incremental = full, quality checks, registry and geo wiring); a completeness test fails
  if a registered silver build has no case
- Edge-case matrices for every typing kind; the last uncovered branches (non-numeric
  GeoJSON area property, incremental build without a changes relation) now tested
- Silver package at 100 % line coverage; CI runs pytest with coverage and gates the
  silver package at >= 95 % (`pytest-cov` added to dev dependencies)
- Docs: `docs/testing.md`

## 2026-11-21 — Milestone 18: incremental silver builds
- `build_typed_table(incremental=True, changes_relation=...)`: recomputes only keys with
  bronze rows ingested after the table's watermark and upserts them in one transaction;
  results match a full rebuild
- New `silver._watermarks` (high-water mark + column-spec hash); automatic full build when
  the table or watermark is missing or the spec changed (`BuildResult.full_reason`)
- `BuildResult.mode` / `processed`; `silver._build_log` records both; cast failures cover
  processed rows, quality counts cover the whole table
- Silver builders take `incremental=`; the transform runner is incremental by default,
  `lakehouse silver --full-refresh` forces a rebuild; geo columns survive upserts
- Fixed the sample output in `docs/silver-framework.md`
- Docs: `docs/silver-incremental.md`; tests in `tests/test_silver_incremental.py`

## 2026-11-20 — Milestone 17: silver transform framework (registry + dependency ordering)
- New `lakehouse.silver.registry`: `Transform` (name, run, depends_on), `Registry` with
  validation, cycle detection, deterministic topological `plan()` (downstream by default,
  optional upstream) and `run()` returning per-step status, duration and result
- Missing inputs (`MissingInputError`) are skips, not failures; a failed step skips only
  its dependents while other branches continue
- Default registry: `reference_seeds`, `crimes`, `service_requests`, `taxi_trips` and
  their `*_geo` steps, so geo cleanup re-runs automatically after a rebuild
- CLI: `lakehouse silver [TRANSFORM...] [--list] [--upstream] [--no-downstream]
  [--areas FILE]`; `lakehouse silver crimes` keeps working
- Docs: `docs/silver-framework.md`; tests in `tests/test_silver_registry.py`

## 2026-11-19 — Milestone 16: SCD Type 2 helper for slowly-changing reference data
- New `lakehouse.scd.apply_scd2`: merges a keyed source into a history table with
  `valid_from` / `valid_to` / `is_current` / `version` / `row_hash`; handles new,
  changed, unchanged, removed (`close_missing`) and reappearing keys; idempotent,
  transactional, forward-only, validates one non-NULL row per key
- `as_of_sql` helper for point-in-time queries
- `lakehouse seed` now maintains `reference.<seed>_history` for every loaded seed and
  reports the changes it recorded
- README project layout fixed (`seeds/` was listed inside `src/lakehouse/`)
- Docs: `docs/scd2.md`; tests in `tests/test_scd.py`

## 2026-11-18 — Milestone 15: shared reference data (seed CSVs)
- New `seeds/community_areas.csv` (77 official community areas) and
  `seeds/police_districts.csv` (22 current CPD districts)
- New `lakehouse.reference`: declarative `SEEDS` (types, key, key range, expected rows);
  validate-then-load into `reference.*` with primary keys in one transaction; SHA-256
  change detection with `reference._seed_log`; bad seeds raise `SeedError` and leave
  existing tables untouched
- CLI: `lakehouse seed [--force]`
- Docs: `docs/reference-data.md` (incl. provenance caveats); tests in `tests/test_reference.py`

## 2026-11-17 — Milestone 14: geospatial cleanup (lat/long validation, community-area lookup)
- New `lakehouse.silver.geo`: per-point `geo_status` (ok, missing, null_island, swapped,
  out_of_range, outside_chicago) against a padded Chicago bounding box, with
  `latitude_clean` / `longitude_clean` (swapped pairs corrected)
- Community-area lookup from a user-supplied GeoJSON (Polygon/MultiPolygon with holes),
  pure-Python point-in-polygon: `community_area_geo`, `community_area_mismatch`,
  `community_area_resolved` (reported value preferred, geometry fills gaps)
- Works on `silver.crimes`, `silver.service_requests` and `silver.taxi_trips`
  (pickup_/dropoff_ prefixes); idempotent; counts logged and returned
- CLI: `lakehouse geo <table> [--areas FILE] [--area-property NAME]`
- Docs: `docs/geo-cleanup.md`; tests in `tests/test_geo.py` (synthetic boundaries)

## 2026-11-16 — Milestone 13: silver taxi trips (fares, durations, outlier flags)
- New `silver.taxi_trips` from `bronze.chicago_taxi_trips__latest`: 21 typed columns
  (timestamps, seconds, miles, fare components, community areas, centroids)
- Derived `duration_minutes`, `avg_speed_mph`, `fare_per_mile`, `tip_pct`
- Eight outlier rules (negative amounts, non-positive or >6 h durations, >200 mi,
  >90 mph, zero distance with a fare, totals >$1,000, totals not matching their
  components) produce `outlier_reasons` and `is_outlier`; trips are flagged, never
  dropped; per-rule counts in the build log
- CLI: `lakehouse silver taxi_trips`; synthetic fixture `tests/fixtures/chicago_taxi_sample.json`
- Docs: `docs/silver-taxi.md`; tests in `tests/test_silver_taxi.py`

## 2026-11-15 — Milestone 12: silver 311 (typed columns, status normalisation)
- New `silver.service_requests` from `bronze.chicago_311_requests__latest`: 19 typed
  columns, raw status kept as `status_raw`, canonical `status`
  (OPEN / COMPLETED / CANCELED / UNKNOWN) via `STATUS_MAP`, plus `is_open`,
  `is_duplicate` ("Open - Dup" or duplicate flag) and `resolution_hours`
- Consistency counts per build (`unknown_status`, `open_with_closed_date`,
  `completed_without_closed_date`, `closed_before_created`); rows are never dropped
- Shared builder: `derived` columns and named `quality_checks`; `silver._build_log`
  gains a `quality` JSON column (added in place)
- CLI: `lakehouse silver service_requests`; synthetic fixture
  `tests/fixtures/chicago_311_sample.json`
- Docs: `docs/silver-311.md`; tests in `tests/test_silver_311.py`

## 2026-11-14 — Milestone 11: silver crimes (typed columns, timestamps, booleans)
- New `lakehouse.silver.typing`: declarative `Column` specs (text, upper, code, int,
  double, bool, timestamp) compiled to DuckDB SQL with safe casts; per-column cast-failure
  counts; transactional `build_typed_table` with a `silver._build_log`
- New `silver.crimes` (21 typed columns + lineage) built from
  `bronze.chicago_crimes__latest`: one row per crime, zero-padded IUCR/beat codes,
  integer district/ward/community area, Y/N/true/false booleans, local-time timestamps
- CLI: `lakehouse silver crimes`
- Docs: `docs/silver-crimes.md`; tests in `tests/test_silver_crimes.py`

## 2026-11-13 — Milestone 10: ADR-001 DuckDB vs Postgres (Phase 1 complete)
- New `docs/adr/`: index, ADR template and ADR-0001 recording why DuckDB (embedded,
  columnar, native Parquet) is the lakehouse engine instead of Postgres, with the accepted
  trade-offs (single writer, no serving layer, DuckDB-specific SQL kept in storage modules)
  and the conditions for revisiting it
- New `tests/test_docs.py`: every relative link in README and docs resolves; ADRs have a
  numbered title, valid status and date, the required sections in order, sequential
  numbering, and an up-to-date entry in the ADR index

## 2026-11-12 — Milestone 9: ingestion metrics report (`lakehouse status`)
- New `lakehouse.status`: per-source rows/keys/duplicates, run counts, last run (id, time,
  records, duration), freshness and staleness, watermark, recent average, API request
  metrics, latest schema fingerprint and last drift severity; totals across sources
- `bronze._ingestion_log` now stores `api_requests`, `api_retries`, `rate_limited`,
  `waited_s` per run from `SocrataClient.stats` (`BronzeStore.write(request_stats=...)`);
  older databases migrated in place
- CLI: `lakehouse status [--json] [--stale-hours H]`; lists never-ingested configured
  sources and unconfigured bronze tables
- Docs: `docs/status.md`; tests in `tests/test_status.py`

## 2026-11-11 — Milestone 8: rate-limit handling (HTTP 429, Retry-After)
- `SocrataClient` treats HTTP 429 (and 503 with `Retry-After`) as rate limits: waits as
  long as `Retry-After` asks (seconds or HTTP date), else exponential backoff
- Separate budgets: `max_rate_limit_retries` (default 5) vs. `max_retries` for other errors;
  waits above `max_retry_after` (default 300 s) raise `RateLimitError` instead of sleeping
- `parse_retry_after`, `RateLimitError`, per-client `RequestStats` (requests, retries,
  rate_limited, waited_s); structured WARNING log per wait; injectable `sleep`
- Docs: `docs/rate-limits.md`; tests in `tests/test_rate_limit.py`

## 2026-11-10 — Milestone 7: Parquet export of bronze (partitioned by ingest date)
- New `lakehouse.storage.export`: `export_source` / `export_all` write bronze tables (or
  their `__latest` views) as Hive-partitioned Parquet (`ingest_date=YYYY-MM-DD/`) via
  DuckDB `COPY`, with per-partition row counts; `read_export` queries them back
- Exports rewrite the source directory, so they are idempotent and drop stale partitions
- CLI: `lakehouse export [source] [--latest] [--out DIR]`
- Docs: `docs/parquet-export.md`; tests in `tests/test_export.py`

## 2026-11-09 — Milestone 6: State of Illinois dataset as a fourth source
- New source `illinois_urbana_arrests`: City of Urbana Police Arrests (`s2ps-ct5e`) on
  data.illinois.gov, the lakehouse's second portal
- Keyed on Socrata system fields `:id` / `:updated_at` because the dataset has no unique
  business key (`incident_number` repeats across arrests in one incident)
- `SourceConfig.uses_system_fields`; `SocrataClient` adds `$select=:*, *` for such sources
- Synthetic fixture `tests/fixtures/illinois_urbana_arrests_sample.json`
- Docs: `docs/sources.md`; tests in `tests/test_illinois_source.py`

## 2026-11-05 — Milestone 5: schema-drift detection between runs
- New `lakehouse.drift`: `compare(old, new)` → `DriftReport` of added/removed fields, type
  widening/narrowing/incompatible changes and nullability, each graded info/warning/breaking
  (tuned for Socrata, which omits null keys and returns small incremental samples)
- `BronzeStore.write` compares each new snapshot with the previous one, logs drift at the
  matching level and stores changes in `bronze._schema_drift`; `last_drift`, `drift_history`
- CLI: `lakehouse drift <source> [--from RUN --to RUN] [--json] [--history] [--fail-on SEV]`
  and `lakehouse ingest --fail-on-drift SEV` (exit status 2, data still lands)
- Docs: `docs/schema-drift.md`; tests in `tests/test_drift.py`

## 2026-11-04 — Milestone 4: schema snapshot per run
- New `lakehouse.schema`: streaming `SchemaInferrer` with JSON vs. inferred types (integer,
  number, boolean, date, timestamp from Socrata strings), type widening, nullability,
  and a shape fingerprint; leading-zero codes like `"018"` stay strings
- `BronzeStore.write` captures a snapshot per non-empty run into `bronze._schema_snapshots`
  (same single pass, keyed by `run_id`); `schema_history` / `schema_snapshot` to read them
- CLI: `lakehouse schema <source> [--run-id ID] [--json] [--history]`
- Docs: `docs/schema-snapshots.md`; tests in `tests/test_schema.py`

## 2026-11-03 — Milestone 3: bronze upsert/dedupe (latest record per key)
- Bronze stays append-only; new `bronze.<source>__latest` view returns one row per key,
  ranked by the source's incremental column, then ingest time, then position in the batch
- `BronzeStore.latest`, `dedupe_stats` and transactional `compact` (drops superseded versions)
- New `ingest_seq` lineage column and `bronze._sources` registry; older tables migrated in place
- CLI: `lakehouse dedupe <source> [--dry-run]`
- Tests isolate root-logger state via a shared `tests/conftest.py`
- Docs: `docs/bronze-dedupe.md`; tests in `tests/test_bronze_dedupe.py`

## 2026-11-02 — Milestone 2: structured logging + run IDs
- New `lakehouse.logging_setup`: per-run IDs via `run_context`, JSON and text formatters,
  idempotent `configure_logging`; `extra=` fields become structured keys
- Every ingestion log line carries the run ID; Socrata retries and page fetches log structured fields
- Bronze rows and `bronze._ingestion_log` record `run_id`; older databases are migrated in place
- CLI: global `--log-json` / `--log-level`, `ingest --run-id`; failures log a traceback and exit 1
- Docs: `docs/logging.md`; tests in `tests/test_logging.py`

## 2026-11-02 — Milestone 1: project foundation
- Project scaffold with `pyproject.toml`, `lakehouse` CLI and source config (`config/sources.yaml`)
- `SocrataClient`: paginated, incremental fetching with exponential-backoff retries
- `BronzeStore`: raw JSON landing in DuckDB with an ingestion log and watermarks
- Offline unit tests with a fixture of sample Chicago crime records
- GitHub Actions CI (ruff + pytest on Python 3.10 and 3.12)
