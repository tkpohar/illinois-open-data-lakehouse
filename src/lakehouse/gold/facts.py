"""Fact tables: ``gold.fact_crime_incidents`` (Milestone 34) and
``gold.fact_service_requests`` (Milestone 35) and ``gold.fact_taxi_trips`` (Milestone 36).

**Crime grain:** one row per crime (``crime_id``), from ``silver.crimes``.
**311 grain:** one row per service request (``sr_number``), from
``silver.service_requests``; see ``SR_DIMENSIONS`` for its keys.
**Taxi grain:** one row per trip (``trip_id``), from ``silver.taxi_trips``; see
``TAXI_DIMENSIONS``.

Dimension keys are computed with the shared key helpers (no lookups):

==================  =========================================  ===================
key                 from                                       dimension
==================  =========================================  ===================
``date_key``        ``occurred_at``                            ``gold.dim_date``
``time_key``        ``occurred_at``                            ``gold.dim_time``
``location_key``    community area, district, ward             ``gold.dim_location``
``crime_type_key``  IUCR, primary type, description            ``gold.dim_crime_type``
==================  =========================================  ===================

Every key that does not exist in its dimension (e.g. a date outside ``dim_date``'s range)
is replaced by that dimension's unknown member and counted, so inner joins never drop a
crime. Measures are additive (``incident_count``, ``arrest_count``, ``domestic_count``).
See ``docs/gold-facts.md``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

import duckdb

from lakehouse.gold.crime_types import crime_type_key_sql
from lakehouse.gold.dates import date_key_sql, time_key_sql
from lakehouse.gold.locations import location_key_sql
from lakehouse.silver.typing import MissingInputError

log = logging.getLogger(__name__)

#: fact key column -> (dimension table, dimension key column, unknown key)
CRIME_DIMENSIONS: dict[str, tuple[str, str, int]] = {
    "date_key": ("gold.dim_date", "date_key", -1),
    "time_key": ("gold.dim_time", "time_key", -1),
    "location_key": ("gold.dim_location", "location_key", 0),
    "crime_type_key": ("gold.dim_crime_type", "crime_type_key", -1),
}


@dataclass
class FactResult:
    table: str
    rows: int
    remapped: dict[str, int] = field(default_factory=dict)  # key -> rows sent to unknown
    unknown: dict[str, int] = field(default_factory=dict)  # key -> rows on unknown member


def _exists(con: duckdb.DuckDBPyConnection, table: str) -> bool:
    schema, name = table.split(".")
    return bool(con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? "
        "AND table_name = ?", [schema, name]).fetchone()[0])


def _conform_keys(con, fact: str, dims: dict[str, tuple[str, str, int]]) -> dict[str, int]:
    """Point keys missing from their dimension at its unknown member; return counts."""
    remapped = {}
    for key, (dim, dim_key, unknown) in dims.items():
        n = con.execute(
            f"SELECT count(*) FROM {fact} WHERE {key} NOT IN (SELECT {dim_key} FROM {dim})"
        ).fetchone()[0]
        if n:
            con.execute(f"UPDATE {fact} SET {key} = {unknown} "
                        f"WHERE {key} NOT IN (SELECT {dim_key} FROM {dim})")
        remapped[key] = int(n)
    return remapped


def _build_fact(con: duckdb.DuckDBPyConnection, table: str, source: str, select_sql: str,
                dims: dict[str, tuple[str, str, int]], hint: str) -> FactResult:
    """Create ``table`` from ``select_sql`` in one transaction, then conform its keys."""
    needed = (source, *dict.fromkeys(d for d, _, _ in dims.values()))
    missing = [t for t in needed if not _exists(con, t)]
    if missing:
        raise MissingInputError(f"{table} needs {', '.join(missing)}; build them first "
                                f"({hint}, `lakehouse gold all`)")
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(f"CREATE OR REPLACE TABLE {table} AS {select_sql}")
        remapped = _conform_keys(con, table, dims)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    rows = int(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])
    unknown = {
        key: int(con.execute(f"SELECT count(*) FROM {table} WHERE {key} = ?",
                             [unk]).fetchone()[0])
        for key, (_, _, unk) in dims.items()
    }
    log.info("Built %s: %d rows", table, rows,
             extra={"table": table, "rows": rows, "remapped": remapped, "unknown": unknown})
    return FactResult(table, rows, remapped, unknown)


def build_fact_crime_incidents(con: duckdb.DuckDBPyConnection) -> FactResult:
    select_sql = f"""
        SELECT
          crime_id,
          case_number,
          {date_key_sql('occurred_at')}                                   AS date_key,
          {time_key_sql('occurred_at')}                                   AS time_key,
          {location_key_sql('community_area', 'district', 'ward')}        AS location_key,
          {crime_type_key_sql('iucr', 'primary_type', 'description')}     AS crime_type_key,
          occurred_at,
          block,
          location_description,
          beat,
          arrest,
          domestic,
          1                                                               AS incident_count,
          CASE WHEN arrest THEN 1 ELSE 0 END                              AS arrest_count,
          CASE WHEN domestic THEN 1 ELSE 0 END                            AS domestic_count,
          latitude,
          longitude,
          updated_at,
          record_key,
          run_id
        FROM silver.crimes
        ORDER BY crime_id
    """
    return _build_fact(con, "gold.fact_crime_incidents", "silver.crimes", select_sql,
                       CRIME_DIMENSIONS, "`lakehouse silver crimes`")


#: 311 fact keys. ``closed_date_key`` is a second role of ``dim_date``: -1 while open.
SR_DIMENSIONS: dict[str, tuple[str, str, int]] = {
    "created_date_key": ("gold.dim_date", "date_key", -1),
    "created_time_key": ("gold.dim_time", "time_key", -1),
    "closed_date_key": ("gold.dim_date", "date_key", -1),
    "location_key": ("gold.dim_location", "location_key", 0),
}

#: Requests resolved within this many hours count towards ``resolved_within_sla_count``.
SLA_HOURS = 72


def build_fact_service_requests(con: duckdb.DuckDBPyConnection) -> FactResult:
    """``gold.fact_service_requests``: one row per 311 request with resolution measures.

    ``resolution_hours`` is additive; average it as
    ``sum(resolution_hours) / sum(resolved_count)`` so open requests don't count as 0.
    """
    select_sql = f"""
        SELECT
          sr_number,
          {date_key_sql('created_at')}                                       AS created_date_key,
          {time_key_sql('created_at')}                                       AS created_time_key,
          {date_key_sql('closed_at')}                                        AS closed_date_key,
          {location_key_sql('community_area', 'police_district', 'ward')}    AS location_key,
          sr_type,
          sr_short_code,
          owner_department,
          origin,
          status,
          is_open,
          is_duplicate,
          created_at,
          closed_at,
          resolution_hours,
          1                                                                  AS request_count,
          CASE WHEN is_open THEN 1 ELSE 0 END                                AS open_count,
          CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END                   AS completed_count,
          CASE WHEN status = 'CANCELED' THEN 1 ELSE 0 END                    AS canceled_count,
          CASE WHEN is_duplicate THEN 1 ELSE 0 END                           AS duplicate_count,
          CASE WHEN resolution_hours IS NOT NULL THEN 1 ELSE 0 END           AS resolved_count,
          CASE WHEN resolution_hours <= {SLA_HOURS} THEN 1 ELSE 0 END
                                                                AS resolved_within_sla_count,
          street_address,
          zip_code,
          latitude,
          longitude,
          last_modified_at,
          record_key,
          run_id
        FROM silver.service_requests
        ORDER BY sr_number
    """
    return _build_fact(con, "gold.fact_service_requests", "silver.service_requests",
                       select_sql, SR_DIMENSIONS, "`lakehouse silver service_requests`")


#: Taxi fact keys. Pickup and dropoff are two roles of ``dim_location`` (community area
#: only: trips carry no district or ward), and of ``dim_date`` / ``dim_time``.
TAXI_DIMENSIONS: dict[str, tuple[str, str, int]] = {
    "pickup_date_key": ("gold.dim_date", "date_key", -1),
    "pickup_time_key": ("gold.dim_time", "time_key", -1),
    "dropoff_date_key": ("gold.dim_date", "date_key", -1),
    "dropoff_time_key": ("gold.dim_time", "time_key", -1),
    "pickup_location_key": ("gold.dim_location", "location_key", 0),
    "dropoff_location_key": ("gold.dim_location", "location_key", 0),
}


def build_fact_taxi_trips(con: duckdb.DuckDBPyConnection) -> FactResult:
    """``gold.fact_taxi_trips``: one row per taxi trip with distance, time and money.

    Outlier trips (see ``silver.taxi_trips``) are kept and flagged: ``outlier_count`` is
    1 for them, and ``clean_trip_count`` is 1 for the rest, so averages can exclude them
    with ``WHERE NOT is_outlier``.
    """
    select_sql = f"""
        SELECT
          trip_id,
          {date_key_sql('trip_start_at')}                           AS pickup_date_key,
          {time_key_sql('trip_start_at')}                           AS pickup_time_key,
          {date_key_sql('trip_end_at')}                             AS dropoff_date_key,
          {time_key_sql('trip_end_at')}                             AS dropoff_time_key,
          {location_key_sql('pickup_community_area', None, None)}   AS pickup_location_key,
          {location_key_sql('dropoff_community_area', None, None)}  AS dropoff_location_key,
          taxi_id,
          company,
          payment_type,
          trip_start_at,
          trip_end_at,
          pickup_census_tract,
          dropoff_census_tract,
          1                                                         AS trip_count,
          trip_seconds,
          duration_minutes,
          trip_miles,
          fare,
          tips,
          tolls,
          extras,
          trip_total,
          CASE WHEN tips > 0 THEN 1 ELSE 0 END                      AS tipped_count,
          CASE WHEN pickup_community_area IS NOT NULL
                AND pickup_community_area = dropoff_community_area
               THEN 1 ELSE 0 END                                    AS same_area_count,
          is_outlier,
          outlier_reasons,
          CASE WHEN is_outlier THEN 1 ELSE 0 END                    AS outlier_count,
          CASE WHEN is_outlier THEN 0 ELSE 1 END                    AS clean_trip_count,
          avg_speed_mph,
          fare_per_mile,
          tip_pct,
          pickup_latitude,
          pickup_longitude,
          dropoff_latitude,
          dropoff_longitude,
          record_key,
          run_id
        FROM silver.taxi_trips
        ORDER BY trip_id
    """
    return _build_fact(con, "gold.fact_taxi_trips", "silver.taxi_trips", select_sql,
                       TAXI_DIMENSIONS, "`lakehouse silver taxi_trips`")
