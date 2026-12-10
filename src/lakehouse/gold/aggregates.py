"""Gold aggregates: pre-summarised tables built from the facts for dashboards.

Milestone 37: ``gold.agg_daily_crime_by_community_area``.

**Grain:** one row per day (``date_key``) and community area (``community_area_key``)
with at least one crime. The table is *sparse*: a missing day/area means zero crimes.
Every crime in ``gold.fact_crime_incidents`` is counted exactly once (checked after the
build). See ``docs/gold-aggregates.md``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import duckdb

from lakehouse.silver.typing import MissingInputError

log = logging.getLogger(__name__)

#: Crime-type categories that get their own count column (see ``dim_crime_type``).
CRIME_CATEGORIES = ("violent", "property", "other", "unclassified")

#: Trailing window, in days (including the current one), for ``crimes_7d``.
ROLLING_DAYS = 7


@dataclass
class AggregateResult:
    table: str
    rows: int
    source_rows: int  # fact rows summarised; equals the sum of the count measure


def _exists(con: duckdb.DuckDBPyConnection, table: str) -> bool:
    schema, name = table.split(".")
    return bool(con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? "
        "AND table_name = ?", [schema, name]).fetchone()[0])


def _require(con: duckdb.DuckDBPyConnection, table: str, needed: tuple[str, ...]) -> None:
    missing = [t for t in needed if not _exists(con, t)]
    if missing:
        raise MissingInputError(f"{table} needs {', '.join(missing)}; build them first "
                                "(`lakehouse gold all`)")


def build_daily_crime_by_community_area(con: duckdb.DuckDBPyConnection) -> AggregateResult:
    table = "gold.agg_daily_crime_by_community_area"
    _require(con, table, ("gold.fact_crime_incidents", "gold.dim_date",
                          "gold.dim_location", "gold.dim_crime_type"))
    categories = ",\n".join(
        f"              count(*) FILTER (WHERE c.category = '{cat}') AS {cat}_crimes"
        for cat in CRIME_CATEGORIES
    )
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(
            f"""
            CREATE OR REPLACE TABLE {table} AS
            WITH daily AS (
              SELECT
                f.date_key,
                d.date,
                l.community_area_key,
                any_value(l.community_area)                         AS community_area,
                any_value(l.community_area_name)                    AS community_area_name,
                sum(f.incident_count)                               AS crimes,
                sum(f.arrest_count)                                 AS arrests,
                sum(f.domestic_count)                               AS domestic_crimes,
{categories},
                count(*) FILTER (WHERE c.is_index_crime)            AS index_crimes
              FROM gold.fact_crime_incidents f
              JOIN gold.dim_date d USING (date_key)
              JOIN gold.dim_location l USING (location_key)
              JOIN gold.dim_crime_type c USING (crime_type_key)
              GROUP BY f.date_key, d.date, l.community_area_key
            )
            SELECT
              *,
              round(100.0 * arrests / crimes, 1)                    AS arrest_rate_pct,
              CASE WHEN date IS NOT NULL THEN sum(crimes) OVER (
                PARTITION BY community_area_key, date IS NULL ORDER BY date
                RANGE BETWEEN INTERVAL {ROLLING_DAYS - 1} DAYS PRECEDING AND CURRENT ROW
              ) END                                                 AS crimes_{ROLLING_DAYS}d
            FROM daily
            ORDER BY date_key, community_area_key
            """
        )
        total, facts = con.execute(
            f"SELECT coalesce(sum(crimes), 0), (SELECT count(*) FROM gold.fact_crime_incidents) "
            f"FROM {table}").fetchone()
        if total != facts:  # can only happen if a fact key escaped its dimension
            raise RuntimeError(f"{table} counts {total} crimes but the fact has {facts}")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    rows = int(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0])
    log.info("Built %s: %d rows from %d crimes", table, rows, facts,
             extra={"table": table, "rows": rows, "source_rows": int(facts)})
    return AggregateResult(table, rows, int(facts))
