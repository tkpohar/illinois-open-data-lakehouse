"""Build the whole gold layer in dependency order: dimensions, facts, then aggregates."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import duckdb

from lakehouse.gold.aggregates import (
    build_311_sla_by_department,
    build_daily_crime_by_community_area,
)
from lakehouse.gold.crime_types import build_crime_types
from lakehouse.gold.dates import build_dim_date, build_dim_time
from lakehouse.gold.facts import (
    build_fact_crime_incidents,
    build_fact_service_requests,
    build_fact_taxi_trips,
)
from lakehouse.gold.locations import build_locations
from lakehouse.silver.typing import MissingInputError


@dataclass
class GoldBuild:
    results: dict[str, Any] = field(default_factory=dict)
    skipped: dict[str, str] = field(default_factory=dict)  # step -> reason


def build_all(con: duckdb.DuckDBPyConnection) -> GoldBuild:
    """Dimensions, then facts. A step whose inputs are missing is skipped with the reason;
    steps that depend on it are skipped too."""
    out = GoldBuild()
    steps = [
        ("dates", lambda: (build_dim_date(con), build_dim_time(con)), ()),
        ("locations", lambda: build_locations(con), ()),
        ("crime_types", lambda: build_crime_types(con), ()),
        ("fact_crime_incidents", lambda: build_fact_crime_incidents(con),
         ("dates", "locations", "crime_types")),
        ("fact_service_requests", lambda: build_fact_service_requests(con),
         ("dates", "locations")),
        ("fact_taxi_trips", lambda: build_fact_taxi_trips(con), ("dates", "locations")),
        ("agg_daily_crime_by_community_area",
         lambda: build_daily_crime_by_community_area(con), ("fact_crime_incidents",)),
        ("agg_311_sla_by_department",
         lambda: build_311_sla_by_department(con), ("fact_service_requests",)),
    ]
    for name, run, deps in steps:
        blocked = [d for d in deps if d in out.skipped]
        if blocked:
            out.skipped[name] = f"needs {', '.join(blocked)}"
            continue
        try:
            out.results[name] = run()
        except MissingInputError as exc:
            out.skipped[name] = str(exc)
    return out
