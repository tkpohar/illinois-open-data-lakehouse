"""The data catalog: every table of the lakehouse, generated from its metadata.

Nothing about the *shape* of the lakehouse is typed by hand:

* **Tables, views, columns and types** come from building the whole lakehouse from the
  offline fixtures in a throwaway in-memory database (``information_schema``).
* **Lineage** is recorded while it is built: every SQL statement the silver and gold
  builders run is captured, and a statement that writes a table reads the other
  schema-qualified tables it names. Bronze views read their base table; bronze tables
  come from their Socrata dataset (``config/sources.yaml``), reference tables from their
  seed file.
* **Grain** is each table's ``unique`` data-quality expectation where it has one
  (``lakehouse.quality.suites``), **checks** are its expectations, and **KPIs** are the
  metrics computed from it (``lakehouse.metrics``).

What a table and a column *mean* is metadata written here (``TABLES``, ``COLUMNS``) or
reused from where it already exists: the silver data dictionary, and the silver column
a gold column was copied from. Every table and every column must have a description:
:func:`collect` raises ``ValueError`` otherwise, so the catalog is complete by
construction, and a description for a table or column that no longer exists is an error
too.

``lakehouse docs catalog`` writes ``docs/catalog.md``; ``lakehouse catalog`` shows the
catalog of a real database with row counts, and ``--comment`` stores the descriptions
in it as table and column comments. See ``docs/catalog.md``.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

DEFAULT_PATH = Path(__file__).resolve().parents[2] / "docs" / "catalog.md"
LAYERS = ("bronze", "reference", "silver", "gold", "ops", "quality")
FLOW_LAYERS = ("bronze", "reference", "silver", "gold")  # drawn in the lineage diagram
LAYER_TITLES = {
    "bronze": "Bronze: raw records as ingested",
    "reference": "Reference: seeded lookup data",
    "silver": "Silver: typed, cleaned, deduplicated",
    "gold": "Gold: star schema for analysis",
    "ops": "Operations: pipeline runs",
    "quality": "Quality: check results",
}
_NAME = r"(bronze|reference|silver|gold|ops|quality)\.(\w+)"
_WRITE = re.compile(
    r"(?:CREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\w*\s+)?(?:TABLE|VIEW)"
    r"|INSERT\s+(?:OR\s+\w+\s+)?INTO|UPDATE|DELETE\s+FROM)\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    + _NAME, re.I)


@dataclass(frozen=True)
class TableMeta:
    description: str
    doc: str | None = None  # page under docs/
    grain: tuple[str, ...] = ()  # when the table has no ``unique`` expectation


_BRONZE_COMMON = ("One row per record per ingestion run: a record fetched again "
                  "(because it changed) is appended, never updated.")

TABLES: dict[str, TableMeta] = {
    "bronze._ingestion_log": TableMeta(
        "One row per ingestion run of a source: records fetched, watermark reached and "
        "API usage.", "status.md", ("source", "run_id")),
    "bronze._schema_drift": TableMeta(
        "Field-level differences between two schema snapshots of a source.",
        "schema-drift.md"),
    "bronze._schema_snapshots": TableMeta(
        "The inferred schema of each source at each ingestion run.",
        "schema-snapshots.md", ("source", "run_id")),
    "bronze._sources": TableMeta(
        "The primary key and incremental column each source was ingested with.",
        "sources.md", ("source",)),
    "reference._seed_log": TableMeta(
        "One row per load of a seed file, with its checksum, so an unchanged file is "
        "skipped.", "reference-data.md"),
    "reference.community_areas": TableMeta(
        "Chicago's 77 community areas, from the seed file.", "reference-data.md"),
    "reference.community_areas_history": TableMeta(
        "Every version of each community area (slowly changing dimension, type 2).",
        "scd2.md", ("community_area", "version")),
    "reference.police_districts": TableMeta(
        "Chicago police districts, from the seed file.", "reference-data.md"),
    "reference.police_districts_history": TableMeta(
        "Every version of each police district (slowly changing dimension, type 2).",
        "scd2.md", ("district", "version")),
    "silver._build_log": TableMeta(
        "One row per build of a silver table: mode, rows processed and cast failures.",
        "silver-incremental.md"),
    "silver._watermarks": TableMeta(
        "How far each silver table has read its bronze source, for incremental builds.",
        "silver-incremental.md", ("table_name",)),
    "silver.crimes": TableMeta(
        "Chicago crime incidents: one typed row per incident, latest version only.",
        "silver-crimes.md"),
    "silver.service_requests": TableMeta(
        "Chicago 311 service requests: one typed row per request, latest version only.",
        "silver-311.md"),
    "silver.taxi_trips": TableMeta(
        "Chicago taxi trips: one typed row per trip with derived speed, fare per mile "
        "and outlier flags.", "silver-taxi.md"),
    "gold.dim_date": TableMeta(
        "Calendar dimension: one row per day, with weeks, months, quarters and Illinois "
        "holidays.", "gold-dates.md"),
    "gold.dim_time": TableMeta(
        "Time-of-day dimension: one row per minute, with hour, quarter hour and period "
        "of the day.", "gold-dates.md"),
    "gold.dim_location": TableMeta(
        "Every combination of community area, police district and ward seen in the "
        "facts, so a fact needs one location key.", "gold-locations.md"),
    "gold.dim_community_area": TableMeta(
        "Community area dimension.", "gold-locations.md"),
    "gold.dim_police_district": TableMeta(
        "Police district dimension, including districts seen in the data that are no "
        "longer current.", "gold-locations.md"),
    "gold.dim_ward": TableMeta("City council ward dimension.", "gold-locations.md"),
    "gold.dim_crime_type": TableMeta(
        "Crime type dimension: one row per IUCR code, with its FBI code and the "
        "violent / property / other category.", "gold-crime-types.md"),
    "gold.fact_crime_incidents": TableMeta(
        "Crime fact: one row per incident, keyed to date, time, location and crime type.",
        "gold-facts.md"),
    "gold.fact_service_requests": TableMeta(
        "311 fact: one row per service request, with resolution time and additive "
        "status counts.", "gold-facts.md"),
    "gold.fact_taxi_trips": TableMeta(
        "Taxi fact: one row per trip, with fares, outlier flags and additive counts.",
        "gold-facts.md"),
    "gold.agg_daily_crime_by_community_area": TableMeta(
        "Crimes per day and community area, by category, with arrests and a 7-day "
        "rolling count.", "gold-aggregates.md"),
    "gold.agg_311_sla_by_department": TableMeta(
        "311 requests per month and department, with resolution statistics and the "
        "resolved-only on-time rate.", "gold-aggregates.md"),
    "ops.pipeline_runs": TableMeta(
        "One row per pipeline run: status, duration and step counts.",
        "run-history.md", ("run_id",)),
    "ops.pipeline_step_runs": TableMeta(
        "One row per step of each pipeline run: status, attempts and duration.",
        "run-history.md", ("run_id", "step")),
    "quality.check_runs": TableMeta(
        "One row per data-quality check run, with counts per status.",
        "dq-results.md", ("check_run_id",)),
    "quality.results": TableMeta(
        "One row per check per check run: status, observed value and details.",
        "dq-results.md"),
}

#: Column descriptions by name, used in every table unless ``COLUMN_OVERRIDES`` has the
#: table's own. Silver tables use the data dictionary; a gold column copied from silver
#: uses the silver description.
COLUMNS: dict[str, str] = {
    # bronze records
    "record_key": "Primary key of the record in its source (as text).",
    "payload": "The record exactly as the API returned it (JSON).",
    "ingested_at": "When this version of the record was ingested (UTC).",
    "run_id": "Id of the ingestion or pipeline run that wrote the row.",
    "ingest_seq": "Order of the record within its ingestion run.",
    # bookkeeping
    "source": "Source name, as in `config/sources.yaml`.",
    "primary_key": "Field used as the record key.",
    "incremental_column": "Field used to fetch only new or changed records.",
    "run_started": "When the ingestion run started (UTC).",
    "run_finished": "When the ingestion run finished (UTC).",
    "records": "Records fetched by the run.",
    "watermark": "Highest value of the incremental column seen so far.",
    "api_requests": "HTTP requests made to the API.",
    "api_retries": "Requests retried after an error or a rate limit.",
    "rate_limited": "Requests refused with HTTP 429.",
    "waited_s": "Seconds spent waiting for rate limits.",
    "old_run_id": "Run of the earlier snapshot.",
    "new_run_id": "Run of the later snapshot.",
    "detected_at": "When the difference was detected (UTC).",
    "field": "Source field that changed.",
    "kind": "added, removed or type_changed.",
    "severity": "info, warning or breaking.",
    "old_type": "Type in the earlier snapshot.",
    "new_type": "Type in the later snapshot.",
    "captured_at": "When the snapshot was taken (UTC).",
    "record_count": "Records the schema was inferred from.",
    "field_count": "Fields in the schema.",
    "fingerprint": "Hash of the schema, to spot changes quickly.",
    "schema": "Field names and inferred types (JSON).",
    "seed": "Seed name.",
    "loaded_at": "When the seed was loaded (UTC).",
    "checksum": "SHA-256 of the seed file.",
    "valid_from": "When this version became valid.",
    "valid_to": "When this version stopped being valid (NULL while current).",
    "version": "Version number of the member, from 1.",
    "row_hash": "Hash of the tracked attributes, to detect changes.",
    "table_name": "Silver table.",
    "built_at": "When the build finished (UTC).",
    "cast_failures": "Values that could not be cast to their type (set to NULL).",
    "quality": "Data-quality gate result of the build (JSON).",
    "mode": "full or incremental.",
    "processed": "Bronze records read by the build.",
    "max_ingested_at": "Newest bronze `ingested_at` already built.",
    "spec_hash": "Hash of the table's column specs; a change forces a full rebuild.",
    "updated_at": "When the watermark was last moved (UTC).",
    # ops
    "pipeline": "Pipeline name.",
    "started_at": "When it started (UTC).",
    "finished_at": "When it finished (UTC).",
    "duration_s": "Duration in seconds.",
    "steps": "Steps in the run.",
    "succeeded": "Steps that succeeded.",
    "failed": "Steps (or checks) that failed.",
    "skipped": "Steps (or checks) that were skipped.",
    "upstream_failed": "Steps not run because a step they need failed.",
    "not_run": "Steps not run for another reason.",
    "trigger": "What started the run: cli, schedule, backfill, ...",
    "params": "Options the run was started with (JSON).",
    "step": "Step name.",
    "step_order": "Position of the step in the run.",
    "attempts": "Attempts made, retries included.",
    "error": "Error message of the last failed attempt.",
    # quality
    "check_run_id": "Id of the check run.",
    "passed": "Checks that passed.",
    "warned": "Checks that warned.",
    "checked_at": "When the check ran (UTC).",
    "check_type": "expectation, freshness or anomaly.",
    "target": "Table, source or series checked.",
    "check_name": "Check name (anomaly checks are named by day).",
    "observed": "The measured value (share of rows passing, hours since the newest "
                "record, z-score).",
    "details": "Failing rows, samples and thresholds (JSON).",
    # gold: keys
    "date_key": "Date as an integer `YYYYMMDD`; -1 when unknown.",
    "time_key": "Time of day as an integer `HHMM`; -1 when unknown.",
    "location_key": "Key into `gold.dim_location`; 0 when the location is unknown.",
    "crime_type_key": "Key into `gold.dim_crime_type`; -1 when unknown.",
    "community_area_key": "Key into `gold.dim_community_area`; -1 when unknown.",
    "district_key": "Key into `gold.dim_police_district`; -1 when unknown.",
    "ward_key": "Key into `gold.dim_ward`; -1 when unknown.",
    "created_date_key": "Date the request was created (`YYYYMMDD`).",
    "created_time_key": "Time the request was created (`HHMM`).",
    "closed_date_key": "Date the request was closed (`YYYYMMDD`); -1 while open.",
    "pickup_date_key": "Date the trip started (`YYYYMMDD`).",
    "pickup_time_key": "Time the trip started (`HHMM`).",
    "dropoff_date_key": "Date the trip ended (`YYYYMMDD`).",
    "dropoff_time_key": "Time the trip ended (`HHMM`).",
    "pickup_location_key": "Location where the trip started; 0 when unknown.",
    "dropoff_location_key": "Location where the trip ended; 0 when unknown.",
    # gold: dates and times
    "date": "The calendar date.",
    "year": "Calendar year.",
    "quarter": "Quarter of the year, 1 to 4.",
    "month": "Month of the year, 1 to 12.",
    "month_name": "Month name (January).",
    "month_short": "Short month name (Jan).",
    "day_of_month": "Day of the month.",
    "day_of_week": "ISO day of the week, 1 (Monday) to 7 (Sunday).",
    "day_name": "Day name (Monday).",
    "day_of_year": "Day of the year, 1 to 366.",
    "iso_week": "ISO week number.",
    "iso_year": "ISO week-numbering year.",
    "is_weekend": "Saturday or Sunday.",
    "week_start": "Monday of the ISO week.",
    "month_start": "First day of the month.",
    "month_end": "Last day of the month.",
    "quarter_start": "First day of the quarter.",
    "year_month": "Month as `YYYY-MM`.",
    "holiday_name": "Illinois state holiday on this date, if any.",
    "is_holiday": "A holiday falls on this date.",
    "is_holiday_observed": "A holiday is observed on this date (moved off a weekend).",
    "is_working_day": "A weekday that is not an observed holiday.",
    "time": "The time of day.",
    "hour": "Hour, 0 to 23.",
    "minute": "Minute, 0 to 59.",
    "hh_mm": "Time as `HH:MM`.",
    "hour_12": "Hour on a 12-hour clock, 1 to 12.",
    "am_pm": "AM or PM.",
    "quarter_hour": "Start of the quarter hour, `HH:MM`.",
    "period_of_day": "night (0-5), morning (6-11), afternoon (12-16), evening (17-20) "
                     "or late evening (21-23).",
    "is_business_hours": "Between 09:00 and 16:59.",
    "is_overnight": "Between 22:00 and 05:59.",
    # gold: locations
    "community_area_name": "Community area name.",
    "district_name": "Police district name.",
    "district_is_current": "The police district still exists.",
    "ward_name": "Ward name.",
    "is_current": "The member still exists (placeholder name otherwise).",
    # gold: crime types
    "fbi_description": "Description of the FBI code.",
    "ucr_part": "Uniform Crime Reporting part: I (index crimes) or II.",
    "category": "violent, property or other.",
    "category_source": "Which rule set the category (FBI code, primary type or none).",
    "is_index_crime": "A UCR part I (index) crime.",
    "fbi_code_variants": "FBI codes seen with this IUCR code in the data.",
    "occurrences": "Incidents with this IUCR code in the data.",
    # gold: additive counts on facts (1 or 0 per row)
    "incident_count": "1 per incident, to sum.",
    "arrest_count": "1 when the incident led to an arrest.",
    "domestic_count": "1 when the incident was domestic.",
    "request_count": "1 per request, to sum.",
    "open_count": "1 when the request is open.",
    "completed_count": "1 when the request is completed.",
    "canceled_count": "1 when the request was canceled.",
    "duplicate_count": "1 when the request is a duplicate.",
    "resolved_count": "1 when the request has a resolution time.",
    "resolved_within_sla_count": "1 when the request was resolved within 72 hours.",
    "trip_count": "1 per trip, to sum.",
    "tipped_count": "1 when the trip has a tip.",
    "same_area_count": "1 when the trip started and ended in the same community area.",
    "outlier_count": "1 when the trip is an outlier.",
    "clean_trip_count": "1 when the trip is not an outlier.",
    # gold: aggregates
    "crimes": "Crime incidents.",
    "arrests": "Incidents with an arrest.",
    "domestic_crimes": "Domestic incidents.",
    "violent_crimes": "Incidents in the violent category.",
    "property_crimes": "Incidents in the property category.",
    "other_crimes": "Incidents in the other category.",
    "unclassified_crimes": "Incidents whose crime type has no category.",
    "index_crimes": "UCR part I (index) incidents.",
    "arrest_rate_pct": "Incidents with an arrest, as a percentage of all incidents.",
    "crimes_7d": "Crimes in the 7 days ending on this date, in this area.",
    "owner_department": "Department responsible for the requests.",
    "requests": "Requests created in the month, duplicates included.",
    "open_requests": "Requests still open.",
    "completed_requests": "Completed requests.",
    "canceled_requests": "Canceled requests.",
    "duplicate_requests": "Duplicate requests.",
    "resolved_requests": "Requests with a resolution time.",
    "resolved_within_sla": "Requests resolved within the target.",
    "sla_hours": "The response-time target, in hours.",
    "sla_pct": "Resolved within the target, as a percentage of resolved requests "
               "(KPI `sr_resolved_on_time_pct`).",
    "total_resolution_hours": "Sum of resolution hours of resolved requests.",
    "avg_resolution_hours": "Mean resolution hours of resolved requests.",
    "median_resolution_hours": "Median resolution hours of resolved requests.",
    "p90_resolution_hours": "90th percentile of resolution hours.",
    "max_resolution_hours": "Longest resolution, in hours.",
}

#: Descriptions that differ by table, as ``schema.table.column``.
COLUMN_OVERRIDES: dict[str, str] = {
    "bronze._sources.source": "Source name.",
    "reference._seed_log.rows": "Rows in the seed file.",
    "reference.community_areas.community_area": "Community area number, 1 to 77.",
    "reference.community_areas.name": "Community area name.",
    "reference.community_areas_history.community_area": "Community area number.",
    "reference.community_areas_history.name": "Community area name in this version.",
    "reference.police_districts.district": "Police district number.",
    "reference.police_districts.name": "Police district name.",
    "reference.police_districts_history.district": "Police district number.",
    "reference.police_districts_history.name": "Police district name in this version.",
    "silver._build_log.source": "Bronze source the table is built from.",
    "silver._build_log.rows": "Rows in the table after the build.",
    "silver._watermarks.source": "Bronze source the table reads.",
    "ops.pipeline_runs.status": "success or failed.",
    "ops.pipeline_runs.run_id": "Id of the pipeline run.",
    "ops.pipeline_step_runs.status": "success, failed, skipped, upstream_failed or "
                                     "not_run.",
    "ops.pipeline_step_runs.run_id": "Pipeline run the step belongs to.",
    "quality.check_runs.run_id": "Pipeline run the checks belonged to, if any.",
    "quality.check_runs.failed": "Checks that failed.",
    "quality.check_runs.skipped": "Checks that were skipped.",
    "quality.results.status": "pass, warn, fail or skipped.",
    "gold.dim_community_area.community_area": "Community area number, 1 to 77.",
    "gold.dim_community_area.name": "Community area name.",
    "gold.dim_police_district.district": "Police district number.",
    "gold.dim_police_district.name": "Police district name.",
    "gold.dim_ward.ward": "Ward number.",
    "gold.dim_ward.name": "Ward name.",
    "gold.dim_location.community_area": "Community area number.",
    "gold.dim_location.district": "Police district number.",
    "gold.dim_location.ward": "Ward number.",
    "gold.agg_daily_crime_by_community_area.community_area": "Community area number.",
    "gold.agg_daily_crime_by_community_area.date": "Day of the crimes.",
    "gold.agg_311_sla_by_department.month_start": "First day of the month the requests "
                                                  "were created in.",
    "gold.agg_311_sla_by_department.year_month": "That month as `YYYY-MM`.",
}


@dataclass
class ColumnEntry:
    name: str
    type: str
    description: str


@dataclass
class TableEntry:
    name: str
    kind: str  # table or view
    description: str
    columns: list[ColumnEntry]
    doc: str | None = None
    grain: tuple[str, ...] = ()
    upstream: list[str] = field(default_factory=list)
    downstream: list[str] = field(default_factory=list)
    origin: str | None = None  # where data enters from outside the lakehouse
    checks: int = 0
    kpis: list[str] = field(default_factory=list)
    rows: int | None = None  # only for a live database
    #: (column, parent table): foreign keys checked by a ``references`` expectation
    references: list[tuple[str, str]] = field(default_factory=list)

    @property
    def layer(self) -> str:
        return self.name.split(".")[0]

    @property
    def internal(self) -> bool:
        return self.name.split(".")[1].startswith("_")


# --- building the lakehouse and recording lineage ---------------------------------------


class _Recorder:
    """A connection that records the SQL it runs and forwards everything else."""

    def __init__(self, con: duckdb.DuckDBPyConnection) -> None:
        self._con = con
        self.statements: list[str] = []

    def execute(self, sql: Any, *args: Any, **kwargs: Any) -> Any:
        if isinstance(sql, str):
            self.statements.append(sql)
        return self._con.execute(sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._con, name)


def lineage_from_sql(statements: Iterable[str]) -> dict[str, set[str]]:
    """Table -> tables it reads, from SQL statements that write a table."""
    edges: dict[str, set[str]] = {}
    for sql in statements:
        match = _WRITE.search(sql)
        if not match:
            continue
        target = f"{match.group(1)}.{match.group(2)}"
        reads = {f"{s}.{t}" for s, t in re.findall(_NAME, sql)} - {target}
        edges.setdefault(target, set()).update(reads)
    return edges


@contextmanager
def _quiet() -> Iterator[None]:
    """Silence the lakehouse's own logging while the throwaway copy is built: the
    catalog describes the build, it is not a run."""
    logger = logging.getLogger("lakehouse")
    level = logger.level
    logger.setLevel(logging.ERROR)
    try:
        yield
    finally:
        logger.setLevel(level)


def build_lakehouse() -> tuple[duckdb.DuckDBPyConnection, dict[str, set[str]]]:
    """The whole lakehouse built from the fixtures in memory, and its recorded lineage.
    The caller closes the connection."""
    from lakehouse.fixtures import load_fixtures
    from lakehouse.gold.build import build_all
    from lakehouse.orchestration import history
    from lakehouse.quality import results
    from lakehouse.reference import load_all
    from lakehouse.silver.registry import REGISTRY
    from lakehouse.storage.bronze import BronzeStore

    store = BronzeStore(":memory:")
    load_fixtures(store)
    real = store.con
    recorder = _Recorder(real)
    store.con = recorder
    try:
        load_all(store)
        REGISTRY.run(store)
        built = build_all(recorder)
    finally:
        store.con = real
    if built.skipped:
        raise RuntimeError(f"gold build skipped steps: {built.skipped}")
    history.ensure_tables(real)
    results.ensure_tables(real)
    lineage = lineage_from_sql(recorder.statements)
    for view, sql in real.execute(
            "SELECT schema_name || '.' || view_name, sql FROM duckdb_views() "
            "WHERE NOT internal").fetchall():
        lineage.setdefault(view, set()).update(
            {f"{s}.{t}" for s, t in re.findall(_NAME, sql)} - {view})
    return real, lineage


# --- collecting the catalog -------------------------------------------------------------


def _physical(con: duckdb.DuckDBPyConnection) -> dict[str, tuple[str, list[tuple[str, str]]]]:
    kinds = dict(con.execute(
        "SELECT table_schema || '.' || table_name, "
        "CASE table_type WHEN 'VIEW' THEN 'view' ELSE 'table' END "
        "FROM information_schema.tables WHERE table_schema IN "
        f"({', '.join(repr(s) for s in LAYERS)})").fetchall())
    out: dict[str, tuple[str, list[tuple[str, str]]]] = {t: (k, []) for t, k in kinds.items()}
    for table, column, dtype in con.execute(
            "SELECT table_schema || '.' || table_name, column_name, data_type "
            "FROM information_schema.columns WHERE table_schema IN "
            f"({', '.join(repr(s) for s in LAYERS)}) "
            "ORDER BY table_schema, table_name, ordinal_position").fetchall():
        out[table][1].append((column, dtype))
    return out


def _silver_descriptions() -> dict[str, dict[str, str]]:
    from lakehouse.silver import dictionary

    return {m.TABLE: {c.name: c.description for c in dictionary.describe_table(m)}
            for m in dictionary.MODULES}


def _bronze_meta(table: str) -> tuple[str, str] | None:
    """Description and origin of a source table or its ``__latest`` view."""
    from lakehouse.config import load_sources

    name = table.split(".")[1]
    base = name.removesuffix("__latest")
    for src in load_sources().values():
        if src.name == base:
            if name.endswith("__latest"):
                return (f"The latest version of each record in `bronze.{base}`.", None)
            return (f"{src.description}, as ingested. {_BRONZE_COMMON}",
                    f"Socrata dataset `{src.dataset_id}` on {src.domain}")
    return None


def collect(con: duckdb.DuckDBPyConnection | None = None,
            lineage: dict[str, set[str]] | None = None,
            row_counts: bool = False) -> list[TableEntry]:
    """Catalog entries for every table, in layer order. Without ``con`` the lakehouse is
    built from the fixtures (the documented catalog); with one, its tables are described
    and, with ``row_counts``, counted. Raises ``ValueError`` when a table or column has no
    description, or a description names something that does not exist."""
    from lakehouse.metrics import METRICS
    from lakehouse.quality.suites import all_suites
    from lakehouse.reference import SEEDS

    own = con is None
    with _quiet():
        if own:
            con, lineage = build_lakehouse()
        try:
            physical = _physical(con)
            counts = {}
            if row_counts:
                for table in physical:
                    counts[table] = con.execute(
                        f"SELECT count(*) FROM {table}").fetchone()[0]
        finally:
            if own:
                con.close()
        silver_docs = _silver_descriptions()
    lineage = lineage or {}
    suites = all_suites()
    entries: dict[str, TableEntry] = {}
    missing: list[str] = []
    glossary_used: set[str] = set()
    for table, (kind, cols) in physical.items():
        meta = TABLES.get(table)
        origin = None
        if meta is None and table.startswith("bronze."):
            bronze = _bronze_meta(table)
            if bronze:
                meta = TableMeta(bronze[0], "sources.md", ("record_key", "run_id")
                                 if kind == "table" else ("record_key",))
                origin = bronze[1]
        if meta is None:
            if own:
                missing.append(f"table {table}")
            continue  # a live database: listed by uncatalogued()
        if table.startswith("reference.") and table.split(".")[1] in SEEDS:
            origin = f"seed file `seeds/{SEEDS[table.split('.')[1]].file}`"
        upstream = sorted(t for t in lineage.get(table, ()) if t in physical)
        columns = []
        for name, dtype in cols:
            # the table's own text, then the silver column it was copied from, then
            # the glossary
            text = (COLUMN_OVERRIDES.get(f"{table}.{name}")
                    or silver_docs.get(table, {}).get(name)
                    or next((silver_docs[u][name] for u in upstream
                             if name in silver_docs.get(u, {})), None))
            if text is None and name in COLUMNS:
                text = COLUMNS[name]
                glossary_used.add(name)
            if text is None:
                if own:
                    missing.append(f"column {table}.{name}")
                    continue
                text = ""
            columns.append(ColumnEntry(name, dtype, text))
        uniques = [e.columns for e in suites.get(table, []) if e.kind == "unique"]
        refs = [(e.column, e.ref_table) for e in suites.get(table, [])
                if e.kind == "references" and e.ref_table in physical]
        entries[table] = TableEntry(
            table, kind, meta.description, columns, meta.doc,
            tuple(uniques[0]) if uniques else meta.grain, upstream, [], origin,
            len(suites.get(table, [])),
            [m.id for m in METRICS.values() if m.source == table], counts.get(table),
            refs)
    if missing:
        raise ValueError("no description for " + ", ".join(sorted(missing)))
    if own:  # only the full build can tell that a description is stale
        stale = sorted(set(TABLES) - set(entries))
        names = {f"{t}.{c.name}" for t, e in entries.items() for c in e.columns}
        stale += sorted(k for k in COLUMN_OVERRIDES if k not in names)
        stale += sorted(f"COLUMNS[{k!r}]" for k in COLUMNS if k not in glossary_used)
        if stale:
            raise ValueError("descriptions of things that do not exist: " + ", ".join(stale))
    for entry in entries.values():
        for parent in entry.upstream:
            entries[parent].downstream.append(entry.name)
    order = {layer: i for i, layer in enumerate(LAYERS)}
    return sorted(entries.values(), key=lambda e: (order[e.layer], e.internal, e.name))


# --- rendering --------------------------------------------------------------------------


def _md(text: str) -> str:
    return text.replace("|", "\\|")


def _anchor(table: str) -> str:
    return table.replace(".", "").lower()  # GitHub's anchor for a "### schema.table"


def _link(table: str) -> str:
    return f"[`{table}`](#{_anchor(table)})"


def _mermaid(entries: list[TableEntry]) -> list[str]:
    shown = [e for e in entries if not e.internal and e.layer in FLOW_LAYERS]
    names = {e.name for e in shown}
    ids = {e.name: e.name.replace(".", "_") for e in shown}
    out = ["```mermaid", "flowchart LR"]
    for layer in LAYERS:
        members = [e for e in shown if e.layer == layer]
        if not members:
            continue
        out.append(f"  subgraph {layer}")
        out += [f"    {ids[e.name]}[\"{e.name.split('.')[1]}\"]" for e in members]
        out.append("  end")
    for e in shown:
        for parent in e.upstream:
            if parent in names:
                out.append(f"  {ids[parent]} --> {ids[e.name]}")
    out.append("```")
    return out


def to_markdown(entries: list[TableEntry]) -> str:
    """The catalog page (``docs/catalog.md``)."""
    from lakehouse.governance import classify

    tables = sum(e.kind == "table" for e in entries)
    views = len(entries) - tables
    columns = sum(len(e.columns) for e in entries)
    out = [
        "# Data catalog",
        "",
        "<!-- Generated by `lakehouse docs catalog` from lakehouse.catalog; do not edit. -->",
        "",
        f"Every table of the lakehouse: {tables} tables and {views} views, {columns} "
        "columns. Tables, columns, types and lineage come from building the lakehouse "
        "from the fixtures; grain and checks from the data-quality suites; KPIs from the "
        "[metrics layer](metrics.md); descriptions from `lakehouse.catalog` and the "
        "[data dictionary](data-dictionary.md). See [how it is built](#how-this-page-is-"
        "built). For a live database with row counts, run `lakehouse catalog`.",
        "",
        "## Lineage",
        "",
        "How data flows from the sources to gold. Bookkeeping tables (names starting "
        "with `_`) and the operations and quality tables, which record the pipeline "
        "rather than data from it, are left out.",
        "",
        *_mermaid(entries),
        "",
        "## Tables",
        "",
    ]
    for layer in LAYERS:
        members = [e for e in entries if e.layer == layer]
        if not members:
            continue
        out += [f"### {LAYER_TITLES[layer]}", "",
                "| Table | Description | Grain | Columns | Checks | KPIs |",
                "|---|---|---|---|---|---|"]
        for e in members:
            grain = ", ".join(f"`{c}`" for c in e.grain) or "—"
            kind = " (view)" if e.kind == "view" else ""
            out.append(f"| {_link(e.name)}{kind} | {_md(e.description)} | {grain} | "
                       f"{len(e.columns)} | {e.checks or '—'} | {len(e.kpis) or '—'} |")
        out.append("")
    out += ["## Table details", ""]
    for e in entries:
        out += [f"### {e.name}", "", _md(e.description), ""]
        facts = [f"- **Kind:** {e.kind}"]
        if e.grain:
            facts.append(f"- **Grain:** one row per {', '.join(f'`{c}`' for c in e.grain)}")
        if e.origin:
            facts.append(f"- **Comes from:** {e.origin}")
        if e.upstream:
            facts.append(f"- **Built from:** {', '.join(_link(t) for t in e.upstream)}")
        if e.references:
            keys = ", ".join(f"`{c}` → {_link(t)}" for c, t in e.references)
            facts.append(f"- **Keys into:** {keys}")
        if e.downstream:
            facts.append(f"- **Feeds:** {', '.join(_link(t) for t in sorted(e.downstream))}")
        if e.checks:
            facts.append(f"- **Data-quality checks:** {e.checks} "
                         "([data quality](data-quality.md))")
        if e.kpis:
            facts.append(f"- **KPIs:** {', '.join(f'`{k}`' for k in e.kpis)} "
                         "([KPI definitions](kpis.md))")
        if e.doc:
            facts.append(f"- **Documentation:** [{e.doc}]({e.doc})")
        out += facts + ["", "| Column | Type | Class | Description |", "|---|---|---|---|"]
        out += [f"| `{c.name}` | {c.type} | {classify(e.name, c.name)} | "
                f"{_md(c.description)} |" for c in e.columns]
        out.append("")
    out += [
        "## How this page is built",
        "",
        "- **Shape:** the lakehouse is built from the offline fixtures in memory and its "
        "`information_schema` is read, so a new table or column appears here as soon as "
        "the code creates it.",
        "- **Lineage:** every SQL statement the reference, silver and gold builders run is "
        "recorded; a statement that writes a table reads the other tables it names. Views "
        "read the tables in their definition.",
        "- **Descriptions:** `TABLES`, `COLUMNS` and `COLUMN_OVERRIDES` in "
        "`lakehouse.catalog`, the silver [data dictionary](data-dictionary.md), and for a "
        "gold column copied from silver, the silver description. A table or column "
        "without a description, or a description of something that no longer exists, "
        "fails the build of this page.",
        "- **Class:** each column's sensitivity class from the [data governance "
        "policy](governance.md).",
        "- **Checked in CI:** `lakehouse docs catalog --check` fails when this page is "
        "stale.",
        "",
    ]
    return "\n".join(out)


def render() -> str:
    return to_markdown(collect())


def write(path: Path | str = DEFAULT_PATH) -> Path:
    path = Path(path)
    path.write_text(render())
    return path


def check(path: Path | str = DEFAULT_PATH) -> bool:
    path = Path(path)
    return path.exists() and path.read_text() == render()


# --- a live database --------------------------------------------------------------------


def _quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


@dataclass
class LiveCatalog:
    present: list[TableEntry]  # catalogued tables in the database, with row counts
    missing: list[str]  # catalogued tables the database does not have (yet)
    uncatalogued: list[str]  # tables in the database the catalog does not describe


def live(con: duckdb.DuckDBPyConnection, entries: list[TableEntry]) -> LiveCatalog:
    """The documented catalog checked against a real database, with its row counts."""
    physical = _physical(con)
    present, missing = [], []
    for e in entries:
        if e.name not in physical:
            missing.append(e.name)
            continue
        e.rows = int(con.execute(f"SELECT count(*) FROM {e.name}").fetchone()[0])
        present.append(e)
    known = {e.name for e in entries}
    return LiveCatalog(present, missing, sorted(t for t in physical if t not in known))


def apply_comments(con: duckdb.DuckDBPyConnection, entries: list[TableEntry]) -> int:
    """Store the descriptions as table and column comments (for the tables and columns
    the database has); returns how many comments were written."""
    physical = _physical(con)
    n = 0
    for e in entries:
        if e.name not in physical:
            continue
        con.execute(f"COMMENT ON {e.kind.upper()} {e.name} IS {_quote(e.description)}")
        n += 1
        have = {c for c, _ in physical[e.name][1]}
        for c in e.columns:
            if c.name in have:
                con.execute(f'COMMENT ON COLUMN {e.name}."{c.name}" IS '
                            f"{_quote(c.description)}")
                n += 1
    return n


def to_dict(e: TableEntry) -> dict[str, Any]:
    return {"table": e.name, "layer": e.layer, "kind": e.kind,
            "description": e.description, "grain": list(e.grain), "rows": e.rows,
            "origin": e.origin, "upstream": e.upstream, "downstream": sorted(e.downstream),
            "references": [{"column": c, "table": t} for c, t in e.references],
            "checks": e.checks, "kpis": e.kpis, "doc": e.doc,
            "columns": [{"name": c.name, "type": c.type, "description": c.description}
                        for c in e.columns]}
