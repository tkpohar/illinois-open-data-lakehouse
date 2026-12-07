"""Fact tables. Milestone 34: ``gold.fact_crime_incidents``.

**Grain:** one row per crime (``crime_id``), from ``silver.crimes``.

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


def build_fact_crime_incidents(con: duckdb.DuckDBPyConnection) -> FactResult:
    table = "gold.fact_crime_incidents"
    missing = [t for t in ("silver.crimes", *(d for d, _, _ in CRIME_DIMENSIONS.values()))
               if not _exists(con, t)]
    if missing:
        raise MissingInputError(f"{table} needs {', '.join(missing)}; build them first "
                                "(`lakehouse silver crimes`, `lakehouse gold all`)")
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(
            f"""
            CREATE OR REPLACE TABLE {table} AS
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
        )
        remapped = _conform_keys(con, table, CRIME_DIMENSIONS)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    rows = int(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])
    unknown = {
        key: int(con.execute(f"SELECT count(*) FROM {table} WHERE {key} = ?",
                             [unk]).fetchone()[0])
        for key, (_, _, unk) in CRIME_DIMENSIONS.items()
    }
    log.info("Built %s: %d rows", table, rows,
             extra={"table": table, "rows": rows, "remapped": remapped, "unknown": unknown})
    return FactResult(table, rows, remapped, unknown)
