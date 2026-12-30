"""The semantic metrics layer: one definition per KPI, many consumers.

Every KPI in ``docs/kpis.md`` is defined here once, as a :class:`Metric`: a *base*
query with one row per grain (a ``day`` column for the period and named dimension
columns) and one aggregate *value* expression over those rows. From that single
definition this module builds the SQL for any period and breakdown, so a dashboard
tile, a CLI table, a test and the reference query printed in the KPI document can never
disagree. See ``docs/metrics.md``.

Consumers: ``lakehouse metrics`` (CLI), ``lakehouse.dashboard`` (tiles), and
``lakehouse docs kpis`` (regenerates the index and the reference queries of
``docs/kpis.md``).
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import duckdb

from lakehouse.gold.facts import SLA_HOURS

DEFAULT_PATH = Path(__file__).resolve().parents[2] / "docs" / "kpis.md"
UNITS = ("count", "count per day", "%", "hours", "USD")
DIRECTIONS = ("up", "down", "context")
#: Placeholder in a value expression for the number of calendar days in the period.
DAYS = "{days}"
CARD_PAYMENTS = ("CREDIT CARD", "MOBILE", "PRCARD")


@dataclass(frozen=True)
class Metric:
    id: str
    title: str
    domain: str
    unit: str
    direction: str
    source: str
    base: str
    value: str
    dimensions: tuple[str, ...]
    #: False for metrics over a window that is not a date range (the last 30 runs).
    periodic: bool = True

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", self.id):
            raise ValueError(f"bad metric id {self.id!r}")
        if self.unit not in UNITS:
            raise ValueError(f"{self.id}: unknown unit {self.unit!r}")
        if self.direction not in DIRECTIONS:
            raise ValueError(f"{self.id}: unknown direction {self.direction!r}")
        if self.source not in self.base:
            raise ValueError(f"{self.id}: the base query does not read {self.source}")

    def sql(self, by: Sequence[str] = (), start: date | None = None,
            end: date | None = None) -> str:
        """The query for this metric, broken down ``by`` dimensions, over the days from
        ``start`` to ``end`` (inclusive; either may be open). Returns the dimension
        columns, then ``value``."""
        by = list(dict.fromkeys(by))
        unknown = [d for d in by if d not in self.dimensions]
        if unknown:
            raise ValueError(f"{self.id} cannot be broken down by {', '.join(unknown)}; "
                             f"it has {', '.join(self.dimensions) or 'no dimensions'}")
        if not self.periodic and (start or end):
            raise ValueError(f"{self.id} is not measured over a date range")
        if start and end and start > end:
            raise ValueError(f"the period starts after it ends ({start} > {end})")
        value = self.value
        if DAYS in value:
            value = value.replace(DAYS, _days(by, start, end))
        where = []
        if start:
            where.append(f"day >= DATE '{start.isoformat()}'")
        if end:
            where.append(f"day <= DATE '{end.isoformat()}'")
        base = "\n".join("    " + line if line else line for line in self.base.splitlines())
        lines = ["WITH base AS (", base, ")",
                 "SELECT " + "".join(f"{d}, " for d in by) + f"{value} AS value",
                 "FROM base"]
        if where:
            lines.append("WHERE " + " AND ".join(where))
        if by:
            cols = ", ".join(by)
            lines += [f"GROUP BY {cols}", f"ORDER BY {cols}"]
        return "\n".join(lines) + "\n"


def _days(by: Sequence[str], start: date | None, end: date | None) -> str:
    """Calendar days a *per day* value divides by: the period when it is given, else the
    days from the first to the last row (of all groups, so a group's quiet days count).
    Broken down by month, each month counts only its own days within that range."""
    hi = f"DATE '{end.isoformat()}'" if end else (
        "max(max(day)) OVER ()" if by else "max(day)")
    lo = f"DATE '{start.isoformat()}'" if start else (
        "min(min(day)) OVER ()" if by else "min(day)")
    if "month" in by:
        hi = f"least(CAST(last_day(min(day)) AS DATE), {hi})"
        lo = f"greatest(CAST(date_trunc('month', min(day)) AS DATE), {lo})"
    return f"({hi} - {lo} + 1)"


# --- base queries -----------------------------------------------------------------------

_CRIMES = """SELECT CAST(f.occurred_at AS DATE) AS day,
       strftime(f.occurred_at, '%Y-%m') AS month,
       coalesce(l.community_area_name, 'Unknown') AS community_area,
       coalesce(t.category, 'Unknown') AS crime_category,
       coalesce(t.primary_type, 'Unknown') AS primary_type,
       f.incident_count, f.arrest_count, f.domestic_count
FROM gold.fact_crime_incidents f
LEFT JOIN gold.dim_location l ON l.location_key = f.location_key
LEFT JOIN gold.dim_crime_type t ON t.crime_type_key = f.crime_type_key"""
_CRIME_DIMS = ("month", "community_area", "crime_category", "primary_type")

_CRIME_AGG = """SELECT date AS day,
       strftime(date, '%Y-%m') AS month,
       coalesce(community_area_name, 'Unknown') AS community_area,
       crimes, violent_crimes
FROM gold.agg_daily_crime_by_community_area"""

_REQUESTS = """SELECT CAST(f.created_at AS DATE) AS day,
       strftime(f.created_at, '%Y-%m') AS month,
       coalesce(f.owner_department, 'UNKNOWN') AS department,
       coalesce(f.sr_type, 'Unknown') AS request_type,
       coalesce(l.community_area_name, 'Unknown') AS community_area,
       f.status, f.is_duplicate, f.resolution_hours, f.request_count, f.duplicate_count,
       f.resolved_count, f.resolved_within_sla_count
FROM gold.fact_service_requests f
LEFT JOIN gold.dim_location l ON l.location_key = f.location_key"""
_REQUEST_DIMS = ("month", "department", "request_type", "community_area")

# Old enough to judge (created at least the target before the newest timestamp in the
# data), not a duplicate, and either still open or completed with a known time.
_ON_TIME = f"""SELECT CAST(f.created_at AS DATE) AS day,
       strftime(f.created_at, '%Y-%m') AS month,
       coalesce(f.owner_department, 'UNKNOWN') AS department,
       coalesce(f.sr_type, 'Unknown') AS request_type,
       coalesce(l.community_area_name, 'Unknown') AS community_area,
       f.status = 'COMPLETED' AND f.resolution_hours <= {SLA_HOURS} AS on_time
FROM gold.fact_service_requests f
LEFT JOIN gold.dim_location l ON l.location_key = f.location_key
WHERE NOT f.is_duplicate
  AND f.created_at <= (SELECT greatest(max(created_at), max(closed_at),
                                       max(last_modified_at))
                       FROM gold.fact_service_requests) - INTERVAL {SLA_HOURS} HOUR
  AND (f.status = 'OPEN' OR (f.status = 'COMPLETED' AND f.resolution_hours IS NOT NULL))"""

_CARD = ", ".join(f"'{p}'" for p in CARD_PAYMENTS)
_TRIPS = f"""SELECT CAST(f.trip_start_at AS DATE) AS day,
       strftime(f.trip_start_at, '%Y-%m') AS month,
       hour(f.trip_start_at) AS hour,
       coalesce(f.company, 'Unknown') AS company,
       coalesce(f.payment_type, 'Unknown') AS payment_type,
       coalesce(l.community_area_name, 'Unknown') AS pickup_area,
       f.payment_type IN ({_CARD}) AS card_paid,
       f.trip_count, f.outlier_count, f.is_outlier, f.fare, f.tips
FROM gold.fact_taxi_trips f
LEFT JOIN gold.dim_location l ON l.location_key = f.pickup_location_key"""
_TRIP_DIMS = ("month", "hour", "company", "payment_type", "pickup_area")

RUN_WINDOW = 30
_RUNS = f"""SELECT pipeline, trigger, status
FROM ops.pipeline_runs
ORDER BY started_at DESC, run_id DESC
LIMIT {RUN_WINDOW}"""

# Each check's latest result; anomaly checks are named per day, so a series counts once.
_CHECKS = """SELECT check_type, target, status
FROM (
    SELECT check_type, target, status, row_number() OVER (
        PARTITION BY check_type, target,
                     CASE WHEN check_type = 'anomaly' THEN 'z_score' ELSE check_name END
        ORDER BY checked_at DESC, rowid DESC) AS rn
    FROM quality.results
)
WHERE rn = 1"""

_CLEAN_CARD = "WHERE NOT is_outlier AND card_paid"

METRICS: dict[str, Metric] = {m.id: m for m in (
    Metric("crimes", "Crimes", "Crime", "count", "context",
           "gold.fact_crime_incidents", _CRIMES, "sum(incident_count)", _CRIME_DIMS),
    Metric("crimes_per_day", "Crimes per day", "Crime", "count per day", "context",
           "gold.fact_crime_incidents", _CRIMES,
           f"sum(incident_count) FILTER (WHERE day IS NOT NULL) / {DAYS}", _CRIME_DIMS),
    Metric("arrest_rate_pct", "Arrest rate", "Crime", "%", "context",
           "gold.fact_crime_incidents", _CRIMES,
           "100.0 * sum(arrest_count) / nullif(sum(incident_count), 0)", _CRIME_DIMS),
    Metric("violent_crime_share_pct", "Violent crime share", "Crime", "%", "down",
           "gold.agg_daily_crime_by_community_area", _CRIME_AGG,
           "100.0 * sum(violent_crimes) / nullif(sum(crimes), 0)",
           ("month", "community_area")),
    Metric("domestic_share_pct", "Domestic share", "Crime", "%", "context",
           "gold.fact_crime_incidents", _CRIMES,
           "100.0 * sum(domestic_count) / nullif(sum(incident_count), 0)", _CRIME_DIMS),
    Metric("service_requests", "311 service requests", "311", "count", "context",
           "gold.fact_service_requests", _REQUESTS,
           "sum(request_count) - sum(duplicate_count)", _REQUEST_DIMS),
    Metric("sr_duplicate_rate_pct", "311 duplicate rate", "311", "%", "context",
           "gold.fact_service_requests", _REQUESTS,
           "100.0 * sum(duplicate_count) / nullif(sum(request_count), 0)", _REQUEST_DIMS),
    Metric("sr_open_requests", "Open 311 requests", "311", "count", "down",
           "gold.fact_service_requests", _REQUESTS,
           "count(*) FILTER (WHERE status = 'OPEN' AND NOT is_duplicate)", _REQUEST_DIMS),
    Metric("sr_on_time_pct", "311 on-time rate", "311", "%", "up",
           "gold.fact_service_requests", _ON_TIME,
           "100.0 * count(*) FILTER (WHERE on_time) / nullif(count(*), 0)", _REQUEST_DIMS),
    Metric("sr_resolved_on_time_pct", "311 on-time rate, resolved only", "311", "%", "up",
           "gold.fact_service_requests", _REQUESTS,
           "100.0 * sum(resolved_within_sla_count) / nullif(sum(resolved_count), 0)",
           _REQUEST_DIMS),
    Metric("sr_median_resolution_hours", "311 median resolution time", "311", "hours",
           "down", "gold.fact_service_requests", _REQUESTS,
           "quantile_cont(resolution_hours, 0.5) FILTER (WHERE status = 'COMPLETED' "
           "AND resolution_hours IS NOT NULL AND NOT is_duplicate)", _REQUEST_DIMS),
    Metric("taxi_trips", "Taxi trips", "Taxi", "count", "context",
           "gold.fact_taxi_trips", _TRIPS, "sum(trip_count)", _TRIP_DIMS),
    Metric("taxi_trips_per_day", "Taxi trips per day", "Taxi", "count per day", "context",
           "gold.fact_taxi_trips", _TRIPS,
           f"sum(trip_count) FILTER (WHERE day IS NOT NULL) / {DAYS}",
           tuple(d for d in _TRIP_DIMS if d != "hour")),
    Metric("taxi_outlier_rate_pct", "Taxi outlier rate", "Taxi", "%", "down",
           "gold.fact_taxi_trips", _TRIPS,
           "100.0 * sum(outlier_count) / nullif(sum(trip_count), 0)", _TRIP_DIMS),
    Metric("taxi_median_fare", "Median taxi fare", "Taxi", "USD", "context",
           "gold.fact_taxi_trips", _TRIPS, "median(fare) FILTER (WHERE NOT is_outlier)",
           _TRIP_DIMS),
    Metric("taxi_tip_rate_pct", "Taxi tip rate", "Taxi", "%", "context",
           "gold.fact_taxi_trips", _TRIPS,
           f"100.0 * sum(tips) FILTER ({_CLEAN_CARD})\n"
           f"       / nullif(sum(fare) FILTER ({_CLEAN_CARD}), 0)", _TRIP_DIMS),
    Metric("pipeline_success_rate_pct", "Pipeline success rate", "Operations", "%", "up",
           "ops.pipeline_runs", _RUNS,
           "100.0 * count(*) FILTER (WHERE status = 'success') / nullif(count(*), 0)",
           ("pipeline", "trigger"), periodic=False),
    Metric("dq_pass_rate_pct", "Data-quality pass rate", "Operations", "%", "up",
           "quality.results", _CHECKS,
           "100.0 * count(*) FILTER (WHERE status = 'pass')\n"
           "       / nullif(count(*) FILTER (WHERE status <> 'skipped'), 0)",
           ("check_type", "target"), periodic=False),
)}


# --- evaluation -------------------------------------------------------------------------


def get(metric_id: str) -> Metric:
    try:
        return METRICS[metric_id]
    except KeyError:
        raise KeyError(f"unknown metric {metric_id!r}; known: {', '.join(METRICS)}") from None


def _number(v: Any) -> Any:
    """DuckDB's HUGEINT sums and decimals as plain ints and floats."""
    if v is None or isinstance(v, (bool, str, date)):
        return v
    if isinstance(v, int):
        return v
    try:
        f = float(v)
    except (TypeError, ValueError):
        return v
    return int(f) if f.is_integer() and not isinstance(v, float) else f


def query(con: duckdb.DuckDBPyConnection, metric_id: str, by: Sequence[str] = (),
          start: date | None = None, end: date | None = None) -> list[dict[str, Any]]:
    """Rows of the metric broken down ``by`` dimensions (one row without ``by``)."""
    cur = con.execute(get(metric_id).sql(by, start, end))
    cols = [d[0] for d in cur.description]
    return [{c: _number(v) for c, v in zip(cols, row, strict=True)}
            for row in cur.fetchall()]


def value(con: duckdb.DuckDBPyConnection, metric_id: str, start: date | None = None,
          end: date | None = None) -> Any:
    """The metric's single value over the period (None when it has no value)."""
    return query(con, metric_id, (), start, end)[0]["value"]


def available(con: duckdb.DuckDBPyConnection, metric_id: str) -> bool:
    """True when the metric's source table exists."""
    schema, name = get(metric_id).source.split(".")
    return bool(con.execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema = ? AND table_name = ?", [schema, name]).fetchone()[0])


def format_value(metric_id: str, v: Any) -> str:
    """Display rounding from the KPI conventions: one decimal for rates and hours, two
    for money, whole counts. Half away from zero, as SQL ``round`` does."""
    if v is None:
        return "—"
    unit = get(metric_id).unit
    digits = {"count": 0, "USD": 2}.get(unit, 1)
    q = _round_half_up(float(v), digits)
    text = f"{q:,.{digits}f}"
    return {"%": text + "%", "USD": "$" + text, "hours": text + " h"}.get(unit, text)


def _round_half_up(v: float, digits: int) -> float:
    from decimal import ROUND_HALF_UP, Decimal

    return float(Decimal(repr(v)).quantize(Decimal(1).scaleb(-digits),
                                           rounding=ROUND_HALF_UP))


# --- docs/kpis.md -----------------------------------------------------------------------


def _index() -> str:
    rows = ["| Id | KPI | Unit | Good direction | Domain |", "|---|---|---|---|---|"]
    rows += [f"| `{m.id}` | {m.title} | {m.unit} | {m.direction} | {m.domain} |"
             for m in METRICS.values()]
    return "\n".join(rows) + "\n"


def render(text: str | None = None) -> str:
    """``docs/kpis.md`` with its index table and every reference query regenerated from
    the metric definitions; the prose is kept as written."""
    text = DEFAULT_PATH.read_text() if text is None else text
    head, sep, rest = text.partition("## Index\n\n")
    if not sep:
        raise ValueError("docs/kpis.md has no '## Index' section")
    body = rest.split("\n## ", 1)
    if len(body) != 2:
        raise ValueError("docs/kpis.md has nothing after the index")
    text = head + sep + _index() + "\n## " + body[1]
    seen = []

    def section(match: re.Match) -> str:
        metric_id, block = match.group(1), match.group(0)
        seen.append(metric_id)
        sql = get(metric_id).sql()
        new, n = re.subn(r"```sql\n.*?```", lambda _: f"```sql\n{sql}```", block,
                         count=1, flags=re.S)
        if n != 1:
            raise ValueError(f"docs/kpis.md: no reference query for {metric_id}")
        return new

    text = re.sub(r"^### `(\w+)` — .*?(?=^##)", section, text, flags=re.S | re.M)
    missing = [m for m in METRICS if m not in seen]
    if missing:
        raise ValueError(f"docs/kpis.md has no entry for {', '.join(missing)}")
    return text


def write(path: Path | str = DEFAULT_PATH) -> Path:
    path = Path(path)
    path.write_text(render(path.read_text()))
    return path


def check(path: Path | str = DEFAULT_PATH) -> bool:
    """True when the index and the reference queries at ``path`` are up to date."""
    path = Path(path)
    if not path.exists():
        return False
    current = path.read_text()
    return current == render(current)
