"""Date and time dimensions: ``gold.dim_date`` and ``gold.dim_time``.

Both use **smart integer keys** so facts can compute them without a lookup:
``date_key = YYYYMMDD`` and ``time_key = HHMM``. Each dimension has an **unknown member**
with key ``-1`` for facts whose timestamp is missing; use ``date_key_sql`` /
``time_key_sql`` in fact builds so every fact row joins. See ``docs/gold-dates.md``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import duckdb

from lakehouse.gold.holidays import federal_holidays, observed

DEFAULT_START = date(2001, 1, 1)  # Chicago crimes start in 2001
UNKNOWN_KEY = -1

log = logging.getLogger(__name__)


def default_end(today: date | None = None) -> date:
    """December 31 of next year, so facts dated a little ahead still join."""
    today = today or date.today()
    return date(today.year + 1, 12, 31)


def date_key_sql(expr: str) -> str:
    """SQL for the ``dim_date`` key of a DATE/TIMESTAMP expression (-1 when NULL)."""
    return f"coalesce(CAST(strftime({expr}, '%Y%m%d') AS INTEGER), {UNKNOWN_KEY})"


def time_key_sql(expr: str) -> str:
    """SQL for the ``dim_time`` key (HHMM) of a TIMESTAMP/TIME expression (-1 when NULL)."""
    return (f"coalesce(CAST(hour({expr}) * 100 + minute({expr}) AS INTEGER), "
            f"{UNKNOWN_KEY})")


@dataclass
class DimResult:
    table: str
    rows: int
    start: date | None = None
    end: date | None = None


def build_dim_date(
    con: duckdb.DuckDBPyConnection, start: date = DEFAULT_START, end: date | None = None
) -> DimResult:
    end = end or default_end()
    if end < start:
        raise ValueError(f"end {end} is before start {start}")
    holidays = []
    # next year too: Jan 1 on a Saturday is observed on Dec 31 of the year before
    for year in range(start.year, end.year + 2):
        for day, name in federal_holidays(year).items():
            holidays.append((day, name, observed(day)))
    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("CREATE OR REPLACE TEMP TABLE _holidays (day DATE, name VARCHAR, obs DATE)")
        con.executemany("INSERT INTO _holidays VALUES (?, ?, ?)", holidays)
        con.execute(
            """
            CREATE OR REPLACE TABLE gold.dim_date AS
            WITH days AS (
              SELECT CAST(d AS DATE) AS d FROM generate_series(?::DATE, ?::DATE, INTERVAL 1 DAY)
                AS t(d)
            )
            SELECT
              CAST(strftime(d, '%Y%m%d') AS INTEGER)        AS date_key,
              d                                             AS date,
              year(d)                                       AS year,
              quarter(d)                                    AS quarter,
              month(d)                                      AS month,
              strftime(d, '%B')                             AS month_name,
              strftime(d, '%b')                             AS month_short,
              day(d)                                        AS day_of_month,
              isodow(d)                                     AS day_of_week,
              strftime(d, '%A')                             AS day_name,
              dayofyear(d)                                  AS day_of_year,
              weekofyear(d)                                 AS iso_week,
              isoyear(d)                                    AS iso_year,
              isodow(d) >= 6                                AS is_weekend,
              CAST(date_trunc('week', d) AS DATE)           AS week_start,
              CAST(date_trunc('month', d) AS DATE)          AS month_start,
              CAST(last_day(d) AS DATE)                     AS month_end,
              CAST(date_trunc('quarter', d) AS DATE)        AS quarter_start,
              strftime(d, '%Y-%m')                          AS year_month,
              h.name                                        AS holiday_name,
              h.name IS NOT NULL                            AS is_holiday,
              o.name IS NOT NULL                            AS is_holiday_observed,
              isodow(d) < 6 AND o.name IS NULL              AS is_working_day
            FROM days
            LEFT JOIN _holidays h ON h.day = days.d
            LEFT JOIN _holidays o ON o.obs = days.d
            UNION ALL
            SELECT -1, NULL, NULL, NULL, NULL, 'Unknown', 'Unk', NULL, NULL, 'Unknown', NULL,
                   NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'Unknown', NULL, FALSE, FALSE,
                   NULL
            ORDER BY date_key
            """,
            [start, end],
        )
        con.execute("DROP TABLE _holidays")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    rows = con.execute("SELECT count(*) FROM gold.dim_date").fetchone()[0]
    log.info("Built gold.dim_date: %d rows (%s..%s)", rows, start, end,
             extra={"table": "gold.dim_date", "rows": rows})
    return DimResult("gold.dim_date", rows, start, end)


#: (name, first hour, last hour) — the hours each period covers
PERIODS = (
    ("night", 0, 5),
    ("morning", 6, 11),
    ("afternoon", 12, 16),
    ("evening", 17, 20),
    ("late evening", 21, 23),
)


def build_dim_time(con: duckdb.DuckDBPyConnection) -> DimResult:
    period = "CASE " + " ".join(
        f"WHEN h BETWEEN {lo} AND {hi} THEN '{name}'" for name, lo, hi in PERIODS
    ) + " END"
    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    con.execute(
        f"""
        CREATE OR REPLACE TABLE gold.dim_time AS
        WITH m AS (SELECT range AS n, range // 60 AS h, range % 60 AS mi FROM range(1440))
        SELECT
          CAST(h * 100 + mi AS INTEGER)                           AS time_key,
          make_time(h, mi, 0)                                     AS time,
          CAST(h AS INTEGER)                                      AS hour,
          CAST(mi AS INTEGER)                                     AS minute,
          printf('%02d:%02d', h, mi)                              AS hh_mm,
          CAST(CASE WHEN h % 12 = 0 THEN 12 ELSE h % 12 END AS INTEGER) AS hour_12,
          CASE WHEN h < 12 THEN 'AM' ELSE 'PM' END                AS am_pm,
          printf('%02d:%02d', h, (mi // 15) * 15)                 AS quarter_hour,
          {period}                                                AS period_of_day,
          h BETWEEN 9 AND 16                                      AS is_business_hours,
          h >= 22 OR h < 6                                        AS is_overnight
        FROM m
        UNION ALL
        SELECT -1, NULL, NULL, NULL, 'Unknown', NULL, NULL, NULL, 'unknown', NULL, NULL
        ORDER BY time_key
        """
    )
    rows = con.execute("SELECT count(*) FROM gold.dim_time").fetchone()[0]
    log.info("Built gold.dim_time: %d rows", rows, extra={"table": "gold.dim_time", "rows": rows})
    return DimResult("gold.dim_time", rows)
