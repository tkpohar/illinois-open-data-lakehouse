"""Location dimensions: community areas, police districts, wards, and their combinations.

Conformed single-geography dimensions, each with an unknown member (key ``-1``):

- ``gold.dim_community_area``: the 77 community areas (from ``reference.community_areas``);
- ``gold.dim_police_district``: current districts (from ``reference.police_districts``)
  plus any other district number that occurs in silver (e.g. districts retired in 2012),
  flagged ``is_current = FALSE`` with a placeholder name;
- ``gold.dim_ward``: City Council wards 1–50.

``gold.dim_location`` combines them: one row per (community area, district, ward)
combination that occurs in silver, plus the all-unknown row. Its key is computed from the
parts, so facts need no lookup::

    location_key = area * 10000 + district * 100 + ward       (unknown/invalid part -> 0)

e.g. area 8, district 18, ward 42 -> ``81842``; nothing known -> ``0``.
See ``docs/gold-locations.md``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

import duckdb

from lakehouse.silver.typing import MissingInputError

UNKNOWN = -1
WARDS = 50

#: Silver tables and their (community area, district, ward) columns (None = not present).
LOCATION_SOURCES: dict[str, tuple[str, str | None, str | None]] = {
    "silver.crimes": ("community_area", "district", "ward"),
    "silver.service_requests": ("community_area", "police_district", "ward"),
    "silver.taxi_trips": ("pickup_community_area", None, None),
    "silver.taxi_trips#dropoff": ("dropoff_community_area", None, None),
}

log = logging.getLogger(__name__)


def _part(expr: str | None, lo: int, hi: int) -> str:
    if expr is None:
        return "0"
    return f"(CASE WHEN {expr} BETWEEN {lo} AND {hi} THEN {expr} ELSE 0 END)"


def location_key_sql(area: str | None, district: str | None, ward: str | None) -> str:
    """SQL computing ``dim_location.location_key`` from silver columns (or None)."""
    return (f"CAST({_part(area, 1, 77)} * 10000 + {_part(district, 1, 99)} * 100 "
            f"+ {_part(ward, 1, WARDS)} AS INTEGER)")


def _exists(con: duckdb.DuckDBPyConnection, table: str) -> bool:
    schema, name = table.split(".")
    return bool(con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? "
        "AND table_name = ?", [schema, name]).fetchone()[0])


@dataclass
class LocationResult:
    rows: dict[str, int] = field(default_factory=dict)
    sources: list[str] = field(default_factory=list)  # silver tables that contributed
    unseeded_districts: list[int] = field(default_factory=list)


def build_locations(con: duckdb.DuckDBPyConnection) -> LocationResult:
    for ref in ("reference.community_areas", "reference.police_districts"):
        if not _exists(con, ref):
            raise MissingInputError(f"{ref} does not exist; run `lakehouse seed` first")
    result = LocationResult()
    combos = []
    for key, (area, district, ward) in LOCATION_SOURCES.items():
        table = key.split("#")[0]
        if not _exists(con, table):
            continue
        if table not in result.sources:
            result.sources.append(table)
        combos.append(
            f"SELECT DISTINCT {location_key_sql(area, district, ward)} AS location_key "
            f"FROM {table}"
        )
    districts_seen = " UNION ".join(
        f"SELECT DISTINCT {d} AS district FROM {k.split('#')[0]} WHERE {d} IS NOT NULL"
        for k, (_, d, _) in LOCATION_SOURCES.items()
        if d and _exists(con, k.split("#")[0])
    ) or "SELECT NULL::BIGINT AS district WHERE FALSE"

    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(
            f"""
            CREATE OR REPLACE TABLE gold.dim_community_area AS
            SELECT CAST(community_area AS INTEGER) AS community_area_key,
                   CAST(community_area AS INTEGER) AS community_area, name
            FROM reference.community_areas
            UNION ALL SELECT {UNKNOWN}, NULL, 'Unknown'
            ORDER BY community_area_key
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TABLE gold.dim_police_district AS
            WITH seen AS ({districts_seen}),
            extra AS (
              SELECT DISTINCT CAST(district AS INTEGER) AS district FROM seen
              WHERE district BETWEEN 1 AND 99
                AND district NOT IN (SELECT district FROM reference.police_districts)
            )
            SELECT CAST(district AS INTEGER) AS district_key, CAST(district AS INTEGER)
                   AS district, name, TRUE AS is_current
            FROM reference.police_districts
            UNION ALL
            SELECT district, district, 'District ' || district || ' (not current)', FALSE
            FROM extra
            UNION ALL SELECT {UNKNOWN}, NULL, 'Unknown', NULL
            ORDER BY district_key
            """
        )
        con.execute(
            f"""
            CREATE OR REPLACE TABLE gold.dim_ward AS
            SELECT CAST(range AS INTEGER) AS ward_key, CAST(range AS INTEGER) AS ward,
                   'Ward ' || range AS name
            FROM range(1, {WARDS + 1})
            UNION ALL SELECT {UNKNOWN}, NULL, 'Unknown'
            ORDER BY ward_key
            """
        )
        keys = " UNION ".join(combos + ["SELECT 0 AS location_key"])
        con.execute(
            f"""
            CREATE OR REPLACE TABLE gold.dim_location AS
            WITH k AS ({keys}),
            parts AS (
              SELECT location_key,
                     CAST(location_key // 10000 AS INTEGER) AS a,
                     CAST(location_key // 100 % 100 AS INTEGER) AS d,
                     CAST(location_key % 100 AS INTEGER) AS w
              FROM k
            )
            SELECT p.location_key,
                   nullif(p.a, 0) AS community_area, coalesce(ca.name, 'Unknown')
                     AS community_area_name,
                   nullif(p.d, 0) AS district, coalesce(pd.name, 'Unknown') AS district_name,
                   pd.is_current AS district_is_current,
                   nullif(p.w, 0) AS ward, coalesce(wd.name, 'Unknown') AS ward_name,
                   CASE WHEN p.a > 0 THEN p.a ELSE {UNKNOWN} END AS community_area_key,
                   CASE WHEN p.d > 0 THEN p.d ELSE {UNKNOWN} END AS district_key,
                   CASE WHEN p.w > 0 THEN p.w ELSE {UNKNOWN} END AS ward_key
            FROM parts p
            LEFT JOIN gold.dim_community_area ca ON ca.community_area = p.a
            LEFT JOIN gold.dim_police_district pd ON pd.district = p.d
            LEFT JOIN gold.dim_ward wd ON wd.ward = p.w
            ORDER BY p.location_key
            """
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    for t in ("dim_community_area", "dim_police_district", "dim_ward", "dim_location"):
        result.rows[f"gold.{t}"] = int(con.execute(f"SELECT count(*) FROM gold.{t}").fetchone()[0])
    result.unseeded_districts = [r[0] for r in con.execute(
        "SELECT district FROM gold.dim_police_district WHERE is_current = FALSE "
        "ORDER BY district").fetchall()]
    log.info("Built location dimensions", extra={"rows": result.rows,
                                                 "unseeded_districts": result.unseeded_districts})
    return result
