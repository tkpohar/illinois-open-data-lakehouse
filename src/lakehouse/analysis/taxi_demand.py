"""Notebook: taxi demand patterns by hour and day of the week.

Reads ``gold.fact_taxi_trips`` with ``gold.dim_date`` (weekday, holidays),
``gold.dim_time`` (period of day) and ``gold.dim_location`` (pickup area).
See ``docs/analysis-taxi-demand.md``.
"""

from __future__ import annotations

from lakehouse.analysis.notebook import Notebook, Param, md, sql

NAME = "taxi-demand"
FACT = "gold.fact_taxi_trips"

PARAMS = (
    Param("top", 10, "rows in the peak-hours and pickup-area tables"),
    Param("min_trips", 20, "pickup areas with fewer trips are left out", minimum=0),
)

# Demand is counted over every trip with a start time, outliers included: an outlier is
# a trip whose recorded fare, distance or speed is implausible, but it still took place.
# Trip characteristics (distance, speed, fares) use clean trips only.
#
# Averages are per calendar day: each weekday's count is divided by how many times that
# weekday occurs between the first and the last trip date, days without trips included.
_BASE = f"""trips AS (
    SELECT f.*, CAST(f.trip_start_at AS DATE) AS trip_date,
           hour(f.trip_start_at) AS hour,
           -- tips are recorded for card and mobile payments, not for cash
           f.payment_type IN ('CREDIT CARD', 'MOBILE', 'PRCARD') AS card_paid
    FROM {FACT} f
    WHERE f.trip_start_at IS NOT NULL
),
calendar AS (
    SELECT d.date, d.day_of_week, d.day_name, d.is_working_day
    FROM gold.dim_date d, (SELECT min(trip_date) AS lo, max(trip_date) AS hi FROM trips) b
    WHERE d.date BETWEEN b.lo AND b.hi
),
dated AS (
    SELECT t.*, c.day_of_week, c.day_name, c.is_working_day
    FROM trips t JOIN calendar c ON c.date = t.trip_date
)"""

_DAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
_GRID_COLUMNS = ",\n       ".join(
    f"round(max(per_day) FILTER (WHERE day_of_week = {i}), 1) AS {d}"
    for i, d in enumerate(_DAYS, start=1))

CELLS = (
    md("""
When Chicago taxis are used: trips by day of the week and hour of the day, from the
gold fact `gold.fact_taxi_trips`. Counts are **average trips per calendar day**: each
day's total is divided by how many such days the data covers, days without trips
included. A period with five Fridays and four Mondays therefore does not make Fridays
look busier. Trip start times are published rounded to 15 minutes, so hours are exact.
"""),
    md("""
## 1. Coverage

Trips without a start time cannot be placed in the week; they are counted here and left
out below. Outliers (implausible fare, distance or speed) still count as demand, but
are left out of the trip characteristics in section 6.
"""),
    sql("coverage", f"""
WITH {_BASE}
SELECT (SELECT min(date) FROM calendar) AS first_day,
       (SELECT max(date) FROM calendar) AS last_day,
       (SELECT count(*) FROM calendar) AS days,
       (SELECT count(*) FROM calendar WHERE is_working_day) AS working_days,
       (SELECT count(*) FROM {FACT}) AS trips,
       (SELECT count(*) FROM {FACT} WHERE trip_start_at IS NULL)
           AS trips_without_start,
       (SELECT count(*) FROM trips WHERE is_outlier) AS outlier_trips,
       (SELECT count(DISTINCT taxi_id) FROM trips) AS taxis,
       (SELECT count(DISTINCT company) FROM trips) AS companies
"""),
    md("""
## 2. Day of the week

`trips_per_day` is the average number of trips on that weekday. `index` compares it with
the average day: 100 is an average day, 150 is half as busy again.
"""),
    sql("weekdays", f"""
WITH {_BASE},
days AS (SELECT day_of_week, day_name, count(*) AS days FROM calendar GROUP BY ALL),
counts AS (SELECT day_of_week, count(*) AS trips FROM dated GROUP BY ALL)
SELECT days.day_of_week, days.day_name, days.days, coalesce(counts.trips, 0) AS trips,
       round(coalesce(counts.trips, 0) / days.days, 1) AS trips_per_day,
       round(100.0 * (coalesce(counts.trips, 0) / days.days)
             / ((SELECT count(*) FROM dated) / (SELECT count(*) FROM calendar)), 0)
           AS index
FROM days LEFT JOIN counts USING (day_of_week)
ORDER BY days.day_of_week
"""),
    md("""
## 3. Hour of the day: working days and other days

Working days are Monday to Friday except observed federal holidays; other days are
weekends and holidays. Each column is the average number of trips in that hour on one
such day. The share columns give each hour's part of the day's trips, so the two curves
can be compared even though working days are busier overall.
"""),
    sql("hours", f"""
WITH {_BASE},
n AS (
    SELECT count(*) FILTER (WHERE is_working_day) AS working,
           count(*) FILTER (WHERE NOT is_working_day) AS other
    FROM calendar
),
hours AS (SELECT range AS hour FROM range(24)),
counts AS (
    SELECT hour, count(*) FILTER (WHERE is_working_day) AS working,
           count(*) FILTER (WHERE NOT is_working_day) AS other
    FROM dated GROUP BY ALL
)
SELECT hours.hour,
       round(coalesce(counts.working, 0) / NULLIF(n.working, 0), 1) AS working_day_trips,
       round(coalesce(counts.other, 0) / NULLIF(n.other, 0), 1) AS other_day_trips,
       round(100.0 * coalesce(counts.working, 0)
             / NULLIF(sum(coalesce(counts.working, 0)) OVER (), 0), 1) AS working_share_pct,
       round(100.0 * coalesce(counts.other, 0)
             / NULLIF(sum(coalesce(counts.other, 0)) OVER (), 0), 1) AS other_share_pct
FROM hours CROSS JOIN n LEFT JOIN counts USING (hour)
ORDER BY hours.hour
"""),
    md("""
## 4. Hour by weekday

The week as a grid: average trips per occurrence of each weekday, per hour. Read along a
row to see a time of day across the week, or down a column for one day's profile.
"""),
    sql("week_grid", f"""
WITH {_BASE},
days AS (SELECT day_of_week, count(*) AS days FROM calendar GROUP BY ALL),
counts AS (SELECT day_of_week, hour, count(*) AS trips FROM dated GROUP BY ALL),
grid AS (
    SELECT h.range AS hour, days.day_of_week,
           coalesce(counts.trips, 0) / days.days AS per_day
    FROM range(24) h CROSS JOIN days
    LEFT JOIN counts ON counts.day_of_week = days.day_of_week AND counts.hour = h.range
)
SELECT hour,
       {_GRID_COLUMNS}
FROM grid
GROUP BY hour
ORDER BY hour
"""),
    md("""
## 5. Peak hours of the week

The `top` busiest weekday-and-hour slots, with each slot's share of an average week's
trips. An even spread would give every slot 0.6% (1/168).
"""),
    sql("peak_hours", f"""
WITH {_BASE},
days AS (SELECT day_of_week, day_name, count(*) AS days FROM calendar GROUP BY ALL),
slots AS (
    SELECT dated.day_of_week, hour, count(*) / any_value(days.days) AS per_day
    FROM dated JOIN days USING (day_of_week)
    GROUP BY ALL
)
SELECT rank() OVER (ORDER BY per_day DESC) AS rank, days.day_name, slots.hour,
       printf('%02d:00-%02d:59', slots.hour, slots.hour) AS slot,
       round(per_day, 1) AS trips_per_day,
       round(100.0 * per_day / sum(per_day) OVER (), 2) AS week_share_pct
FROM slots JOIN days USING (day_of_week)
ORDER BY per_day DESC, slots.day_of_week, slots.hour
LIMIT {{top}}
"""),
    md("""
## 6. Trips by time of day

What trips look like at each time of day (periods from `gold.dim_time`), on clean trips
only. `mph` is total distance over total time (per-trip speeds are not averaged), so
congestion shows up as a lower speed. `tip_pct` is tips over fares for card and mobile
payments only, because cash tips are not recorded.
"""),
    sql("by_period", f"""
WITH {_BASE}
SELECT t.period_of_day, min(t.hour) AS from_hour, count(*) AS clean_trips,
       round(median(d.trip_miles), 2) AS median_miles,
       round(median(d.duration_minutes), 1) AS median_minutes,
       round(60 * sum(d.trip_miles) FILTER (WHERE d.duration_minutes > 0)
             / NULLIF(sum(d.duration_minutes) FILTER (WHERE d.duration_minutes > 0), 0), 1)
           AS mph,
       round(median(d.fare), 2) AS median_fare,
       round(100.0 * sum(d.tips) FILTER (WHERE d.card_paid)
             / NULLIF(sum(d.fare) FILTER (WHERE d.card_paid), 0), 1) AS tip_pct
FROM dated d JOIN gold.dim_time t ON t.time_key = d.pickup_time_key
WHERE NOT d.is_outlier
GROUP BY t.period_of_day
ORDER BY from_hour
"""),
    md("""
## 7. Pickup areas and when they are busy

The `top` pickup community areas by trips (with at least `min_trips`), and the share of
each area's trips in each period of the day. Areas with offices, nightlife or an airport
can peak at quite different times, which a citywide curve hides.
"""),
    sql("pickup_areas", f"""
WITH {_BASE}
SELECT l.community_area, l.community_area_name AS area, count(*) AS trips,
       round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS share_pct,
       round(100.0 * count(*) FILTER (WHERE t.period_of_day = 'night') / count(*), 1)
           AS night_pct,
       round(100.0 * count(*) FILTER (WHERE t.period_of_day = 'morning') / count(*), 1)
           AS morning_pct,
       round(100.0 * count(*) FILTER (WHERE t.period_of_day = 'afternoon') / count(*), 1)
           AS afternoon_pct,
       round(100.0 * count(*) FILTER (WHERE t.period_of_day IN ('evening', 'late evening'))
             / count(*), 1) AS evening_pct,
       round(100.0 * count(*) FILTER (WHERE NOT d.is_working_day) / count(*), 1)
           AS non_working_day_pct
FROM dated d
JOIN gold.dim_location l ON l.location_key = d.pickup_location_key
JOIN gold.dim_time t ON t.time_key = d.pickup_time_key
WHERE l.community_area IS NOT NULL
GROUP BY ALL
HAVING count(*) >= {{min_trips}}
ORDER BY trips DESC, l.community_area
LIMIT {{top}}
"""),
    md("""
## Reading the results

- `share_pct` in section 7 is a share of trips **with a known pickup area**. The portal
  hides the pickup area of trips in sparse census tracts, so outlying areas are
  under-counted.
- These are taxis only. Ride-hailing (TNP) trips are a separate, larger dataset, so a
  fall in taxi demand is not a fall in travel.
- Holidays are few; a single holiday can move the "other days" curve in a short period.
"""),
)

NOTEBOOK = Notebook(
    name=NAME,
    title="Taxi demand by hour and day of the week",
    cells=CELLS,
    params=PARAMS,
    requires=(FACT, "gold.dim_date", "gold.dim_time", "gold.dim_location"),
)
