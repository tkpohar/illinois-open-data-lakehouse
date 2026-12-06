"""Crime-type dimension: ``gold.dim_crime_type``.

**Grain:** one row per (IUCR code, primary type, description) combination that occurs in
``silver.crimes``, plus an unknown member. The key is derived from those three values
(first 15 hex digits of an MD5, as BIGINT), so facts compute it without a lookup
(``crime_type_key_sql``), and it is stable across rebuilds and DuckDB versions.

**Classification.** ``fbi_code`` is the code most often reported for the combination.
From it come the FBI description, the UCR part (I = index offences, II = the rest)
and a category: ``violent``, ``property`` or ``other``. When the FBI code is missing,
the category falls back to the primary type, but only where that is unambiguous
(HOMICIDE → violent, THEFT → property, …). ASSAULT and BATTERY can be simple (Part II)
or aggravated (Part I), so without an FBI code they stay ``unclassified``.
``category_source`` says which rule applied. See ``docs/gold-crime-types.md``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

import duckdb

from lakehouse.silver.typing import MissingInputError

UNKNOWN_KEY = -1

#: FBI code -> (description, UCR part, category). Codes as used by the Chicago Police
#: Department's crimes data (two characters, zero-padded).
FBI_CODES: dict[str, tuple[str, str, str]] = {
    "01A": ("Homicide 1st & 2nd Degree", "I", "violent"),
    "01B": ("Involuntary Manslaughter", "I", "other"),
    "02": ("Criminal Sexual Assault", "I", "violent"),
    "03": ("Robbery", "I", "violent"),
    "04A": ("Aggravated Assault", "I", "violent"),
    "04B": ("Aggravated Battery", "I", "violent"),
    "05": ("Burglary", "I", "property"),
    "06": ("Larceny", "I", "property"),
    "07": ("Motor Vehicle Theft", "I", "property"),
    "08A": ("Simple Assault", "II", "other"),
    "08B": ("Simple Battery", "II", "other"),
    "09": ("Arson", "I", "property"),
    "10": ("Forgery & Counterfeiting", "II", "other"),
    "11": ("Fraud", "II", "other"),
    "12": ("Embezzlement", "II", "other"),
    "13": ("Stolen Property", "II", "other"),
    "14": ("Vandalism", "II", "other"),
    "15": ("Weapons Violation", "II", "other"),
    "16": ("Prostitution", "II", "other"),
    "17": ("Criminal Sexual Abuse", "II", "other"),
    "18": ("Drug Abuse", "II", "other"),
    "19": ("Gambling", "II", "other"),
    "20": ("Offenses Against Family", "II", "other"),
    "22": ("Liquor License", "II", "other"),
    "24": ("Disorderly Conduct", "II", "other"),
    "26": ("Misc Non-Index Offense", "II", "other"),
}

#: Primary types whose category is unambiguous without an FBI code.
PRIMARY_TYPE_CATEGORY: dict[str, str] = {
    "HOMICIDE": "violent",
    "ROBBERY": "violent",
    "CRIMINAL SEXUAL ASSAULT": "violent",
    "CRIM SEXUAL ASSAULT": "violent",
    "BURGLARY": "property",
    "THEFT": "property",
    "MOTOR VEHICLE THEFT": "property",
    "ARSON": "property",
}

log = logging.getLogger(__name__)


def _norm_fbi(expr: str) -> str:
    """'6' -> '06', '8b' -> '08B'; NULL stays NULL."""
    return (f"CASE WHEN regexp_matches(upper({expr}), '^[0-9][A-Z]?$') "
            f"THEN '0' || upper({expr}) ELSE upper({expr}) END")


def crime_type_key_sql(iucr: str, primary_type: str, description: str) -> str:
    """SQL for ``crime_type_key`` from silver columns (``-1`` when all three are NULL)."""
    triple = (f"coalesce({iucr}, '') || '|' || coalesce({primary_type}, '') || '|' || "
              f"coalesce({description}, '')")
    return (f"CASE WHEN {iucr} IS NULL AND {primary_type} IS NULL AND {description} IS NULL "
            f"THEN {UNKNOWN_KEY} ELSE CAST(('0x' || substr(md5({triple}), 1, 15)) AS BIGINT) END")


@dataclass
class CrimeTypeResult:
    rows: int
    categories: dict[str, int]
    missing_fbi_code: int  # combinations whose rows never carry an FBI code
    unknown_fbi_codes: list[str]  # FBI codes found in silver but not in FBI_CODES


def build_crime_types(con: duckdb.DuckDBPyConnection) -> CrimeTypeResult:
    exists = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'silver' "
        "AND table_name = 'crimes'").fetchone()[0]
    if not exists:
        raise MissingInputError("silver.crimes does not exist; run `lakehouse silver crimes`")
    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("CREATE OR REPLACE TEMP TABLE _fbi (fbi_code VARCHAR, fbi_description "
                    "VARCHAR, ucr_part VARCHAR, category VARCHAR)")
        con.executemany("INSERT INTO _fbi VALUES (?, ?, ?, ?)",
                        [(k, *v) for k, v in FBI_CODES.items()])
        con.execute("CREATE OR REPLACE TEMP TABLE _ptype (primary_type VARCHAR, "
                    "category VARCHAR)")
        con.executemany("INSERT INTO _ptype VALUES (?, ?)", list(PRIMARY_TYPE_CATEGORY.items()))
        key = crime_type_key_sql("iucr", "primary_type", "description")
        con.execute(
            f"""
            CREATE OR REPLACE TABLE gold.dim_crime_type AS
            WITH c AS (
              SELECT {key} AS crime_type_key, iucr, primary_type, description,
                     {_norm_fbi('fbi_code')} AS fbi_code
              FROM silver.crimes
            ),
            combos AS (
              SELECT crime_type_key, any_value(iucr) AS iucr,
                     any_value(primary_type) AS primary_type,
                     any_value(description) AS description,
                     mode(fbi_code) AS fbi_code,
                     count(DISTINCT fbi_code) AS fbi_code_variants,
                     count(*) AS occurrences
              FROM c WHERE crime_type_key <> {UNKNOWN_KEY} GROUP BY crime_type_key
            )
            SELECT c.crime_type_key, c.iucr, c.primary_type, c.description, c.fbi_code,
                   f.fbi_description, f.ucr_part,
                   coalesce(f.category, p.category, 'unclassified') AS category,
                   CASE WHEN f.category IS NOT NULL THEN 'fbi_code'
                        WHEN p.category IS NOT NULL THEN 'primary_type'
                        ELSE 'none' END AS category_source,
                   f.ucr_part = 'I' AS is_index_crime,
                   c.fbi_code_variants, c.occurrences
            FROM combos c
            LEFT JOIN _fbi f USING (fbi_code)
            LEFT JOIN _ptype p USING (primary_type)
            UNION ALL
            SELECT {UNKNOWN_KEY}, NULL, 'UNKNOWN', 'UNKNOWN', NULL, NULL, NULL, 'unclassified',
                   'none', NULL, 0,
                   (SELECT count(*) FROM c WHERE crime_type_key = {UNKNOWN_KEY})
            ORDER BY primary_type, description, iucr
            """
        )
        con.execute("DROP TABLE _fbi")
        con.execute("DROP TABLE _ptype")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    rows = int(con.execute("SELECT count(*) FROM gold.dim_crime_type").fetchone()[0])
    categories = dict(con.execute(
        "SELECT category, count(*) FROM gold.dim_crime_type WHERE crime_type_key <> -1 "
        "GROUP BY 1 ORDER BY 1").fetchall())
    missing = int(con.execute(
        "SELECT count(*) FROM gold.dim_crime_type WHERE fbi_code IS NULL "
        "AND crime_type_key <> -1").fetchone()[0])
    unknown_codes = [r[0] for r in con.execute(
        "SELECT fbi_code FROM gold.dim_crime_type WHERE fbi_code IS NOT NULL "
        "AND fbi_description IS NULL ORDER BY 1").fetchall()]
    log.info("Built gold.dim_crime_type: %d rows", rows,
             extra={"categories": categories, "missing_fbi_code": missing,
                    "unknown_fbi_codes": unknown_codes})
    return CrimeTypeResult(rows, categories, missing, unknown_codes)
