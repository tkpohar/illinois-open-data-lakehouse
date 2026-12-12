"""Expectation suites for the gold layer: grain, uniqueness, keys and reconciliation.

Each gold table gets three kinds of checks (all ``severity="error"``):

* **Grain / uniqueness**: the declared grain columns are unique and not NULL.
* **Keys**: every dimension key in a fact or aggregate exists in its dimension
  (``references``), and every dimension has exactly one unknown member.
* **Reconciliation**: facts have exactly as many rows as their silver source and keep
  its totals; aggregates add up to their fact. A difference means rows were lost or
  duplicated between layers.

Run them with ``lakehouse dq --gold`` after ``lakehouse gold all``. They are kept apart
from the silver/reference ``SUITES`` so that a lakehouse without gold tables (e.g. the
silver DQ gate) is unaffected. See ``docs/gold-quality.md``.
"""

from __future__ import annotations

from lakehouse.gold.facts import CRIME_DIMENSIONS, SR_DIMENSIONS, TAXI_DIMENSIONS
from lakehouse.quality.expectations import (
    Expectation,
    in_range,
    not_null,
    reconciles,
    references,
    unique,
)

D, T = "gold.dim_date", "gold.dim_time"
L, CT, CA = "gold.dim_location", "gold.dim_crime_type", "gold.dim_community_area"
PD, W = "gold.dim_police_district", "gold.dim_ward"
FC, FS, FT = "gold.fact_crime_incidents", "gold.fact_service_requests", "gold.fact_taxi_trips"
AC, AS = "gold.agg_daily_crime_by_community_area", "gold.agg_311_sla_by_department"
SC, SS, ST = "silver.crimes", "silver.service_requests", "silver.taxi_trips"

#: Minutes in a day plus the unknown member.
TIME_ROWS = 24 * 60 + 1


def _dimension(table: str, key: str, unknown: int, *extra: Expectation) -> list[Expectation]:
    return [
        not_null(table, key),
        unique(table, key),
        reconciles(table, f"count(*) FILTER (WHERE {key} = {unknown})", None, "1",
                   name=f"unknown_member:{key}={unknown}"),
        *extra,
    ]


def _keys(table: str, dims: dict[str, tuple[str, str, int]]) -> list[Expectation]:
    out: list[Expectation] = []
    for key, (dim, dim_key, _) in dims.items():
        out += [not_null(table, key), references(table, key, dim, dim_key)]
    return out


def _flags(table: str, *columns: str) -> list[Expectation]:
    return [in_range(table, c, 0, 1) for c in columns]


GOLD_SUITES: dict[str, list[Expectation]] = {
    D: _dimension(D, "date_key", -1, unique(D, "date")),
    T: _dimension(T, "time_key", -1,
                  reconciles(T, "count(*)", None, str(TIME_ROWS), name="rows:one_per_minute")),
    L: _dimension(L, "location_key", 0,
                  references(L, "community_area_key", CA),
                  references(L, "district_key", PD),
                  references(L, "ward_key", W)),
    CT: _dimension(CT, "crime_type_key", -1),
    CA: _dimension(CA, "community_area_key", -1),
    PD: _dimension(PD, "district_key", -1),
    W: _dimension(W, "ward_key", -1),
    FC: [
        not_null(FC, "crime_id"),
        unique(FC, "crime_id"),
        *_keys(FC, CRIME_DIMENSIONS),
        in_range(FC, "incident_count", 1, 1),
        *_flags(FC, "arrest_count", "domestic_count"),
        reconciles(FC, "count(*)", SC, name="reconciles:rows=silver.crimes"),
        reconciles(FC, "count(DISTINCT crime_id)", SC,
                   name="reconciles:crime_ids=silver.crimes"),
        reconciles(FC, "sum(arrest_count)", SC, "count(*) FILTER (WHERE arrest)",
                   name="reconciles:arrests=silver.crimes"),
        reconciles(FC, "sum(domestic_count)", SC, "count(*) FILTER (WHERE domestic)",
                   name="reconciles:domestic=silver.crimes"),
    ],
    FS: [
        not_null(FS, "sr_number"),
        unique(FS, "sr_number"),
        *_keys(FS, SR_DIMENSIONS),
        in_range(FS, "request_count", 1, 1),
        *_flags(FS, "open_count", "completed_count", "canceled_count", "duplicate_count",
                "resolved_count", "resolved_within_sla_count"),
        in_range(FS, "resolution_hours", 0),
        reconciles(FS, "count(*)", SS, name="reconciles:rows=silver.service_requests"),
        reconciles(FS, "sum(open_count)", SS, "count(*) FILTER (WHERE is_open)",
                   name="reconciles:open=silver.service_requests"),
        reconciles(FS, "sum(resolution_hours)", SS, "sum(resolution_hours)", tolerance=0.01,
                   name="reconciles:resolution_hours=silver.service_requests"),
        reconciles(FS, "count(*) FILTER (WHERE closed_date_key = -1)", SS,
                   "count(*) FILTER (WHERE closed_at IS NULL)",
                   name="reconciles:not_closed=silver.service_requests"),
    ],
    FT: [
        not_null(FT, "trip_id"),
        unique(FT, "trip_id"),
        *_keys(FT, TAXI_DIMENSIONS),
        in_range(FT, "trip_count", 1, 1),
        *_flags(FT, "tipped_count", "same_area_count", "outlier_count", "clean_trip_count"),
        reconciles(FT, "count(*)", ST, name="reconciles:rows=silver.taxi_trips"),
        reconciles(FT, "sum(trip_total)", ST, tolerance=0.01,
                   name="reconciles:trip_total=silver.taxi_trips"),
        reconciles(FT, "sum(trip_miles)", ST, tolerance=0.01,
                   name="reconciles:trip_miles=silver.taxi_trips"),
        reconciles(FT, "sum(outlier_count)", ST, "count(*) FILTER (WHERE is_outlier)",
                   name="reconciles:outliers=silver.taxi_trips"),
    ],
    AC: [
        not_null(AC, "date_key"),
        not_null(AC, "community_area_key"),
        unique(AC, "date_key", "community_area_key"),
        references(AC, "date_key", D),
        references(AC, "community_area_key", CA),
        in_range(AC, "crimes", 1),
        reconciles(AC, "sum(crimes)", FC, "count(*)", name="reconciles:crimes=fact"),
        reconciles(AC, "sum(arrests)", FC, "sum(arrest_count)",
                   name="reconciles:arrests=fact"),
        reconciles(AC, "sum(domestic_crimes)", FC, "sum(domestic_count)",
                   name="reconciles:domestic=fact"),
        reconciles(AC, "sum(violent_crimes + property_crimes + other_crimes "
                       "+ unclassified_crimes)", AC, "sum(crimes)",
                   name="reconciles:categories=crimes"),
    ],
    AS: [
        not_null(AS, "owner_department"),
        unique(AS, "month_start", "owner_department"),
        in_range(AS, "requests", 1),
        in_range(AS, "sla_pct", 0, 100),
        reconciles(AS, "sum(requests)", FS, "count(*)", name="reconciles:requests=fact"),
        reconciles(AS, "sum(resolved_requests)", FS, "sum(resolved_count)",
                   name="reconciles:resolved=fact"),
        reconciles(AS, "sum(resolved_within_sla)", FS, "sum(resolved_within_sla_count)",
                   name="reconciles:within_sla=fact"),
        reconciles(AS, "sum(total_resolution_hours)", FS, "sum(resolution_hours)",
                   tolerance=0.01, name="reconciles:resolution_hours=fact"),
    ],
}
