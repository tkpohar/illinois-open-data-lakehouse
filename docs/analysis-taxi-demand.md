# Analysis: taxi demand by hour and day of the week

A SQL analysis notebook over the gold layer. It shows when Chicago taxis are used: by
day of the week, by hour, on working days against weekends and holidays, and where
pickups happen at each time of day.

```bash
lakehouse run --fixtures --db lh.duckdb
lakehouse analysis taxi-demand --db lh.duckdb --min-trips 0         # Markdown report
lakehouse analysis taxi-demand --db lh.duckdb --top 20 --out reports/taxi-demand.md
lakehouse analysis taxi-demand --db lh.duckdb --json
lakehouse analysis taxi-demand --ipynb notebooks/taxi_demand_by_hour_and_day.ipynb
```

It uses the same notebook framework as the [crime-trends](analysis-crime-trends.md) and
[311 response-time](analysis-311-response.md) analyses. The Jupyter notebook is
[`notebooks/taxi_demand_by_hour_and_day.ipynb`](../notebooks/taxi_demand_by_hour_and_day.ipynb).

## Input

- [`gold.fact_taxi_trips`](gold-facts.md): one row per trip.
- [`gold.dim_date`](gold-dates.md): weekday, and whether a day is a working day
  (Monday to Friday, not an observed federal holiday).
- `gold.dim_time`: period of the day (night 0–5, morning 6–11, afternoon 12–16, evening
  17–20, late evening 21–23).
- `gold.dim_location`: the pickup community area.

## Sections

| # | Cell | Question |
|---|---|---|
| 1 | `coverage` | Days covered, working days, trips, trips without a start time, outliers, taxis, companies |
| 2 | `weekdays` | Average trips per weekday, and an index against the average day (100) |
| 3 | `hours` | Average trips per hour on working days and on other days, plus each hour's share of the day |
| 4 | `week_grid` | Hour by weekday grid: 24 rows, Monday to Sunday |
| 5 | `peak_hours` | The busiest weekday-and-hour slots, with their share of an average week |
| 6 | `by_period` | Clean trips per period of the day: median distance, duration and fare, speed, tip rate |
| 7 | `pickup_areas` | Busiest pickup areas and the share of their trips in each period, and on non-working days |

## Method

- **Averages per calendar day, not totals.** A month has four or five of each
  weekday, so totals favour the weekdays that occur five times. Each count is divided by
  the number of such days between the first and last trip date, **days without any trips
  included**. In the tests, July 2025 has five Tuesdays, one of them with no trips, and
  the Tuesday average divides by five.
- **Working days vs. other days.** Observed federal holidays (from `gold.dim_date`) are
  grouped with weekends rather than with the weekday they fall on, because nobody
  commutes on them. The share columns put both curves on the same scale, so their shapes
  can be compared even though one kind of day is busier.
- **Demand includes outliers.** An outlier trip (implausible fare, distance or speed;
  see [silver taxi](silver-taxi.md)) still happened, so it counts as demand. It is left
  out of the characteristics in section 6.
- **Ratios are recomputed, not averaged.** Speed is total distance over total time, and
  the tip rate is total tips over total fares. Per-trip ratios are not averaged, as
  [gold facts](gold-facts.md) advises.
- **Tips only where they are recorded.** Cash tips are not in the data, so the tip rate
  uses card and mobile payments only (`CREDIT CARD`, `MOBILE`, `PRCARD`).
- **Unknown pickup areas.** The portal hides the pickup area of trips in sparse census
  tracts, so those trips are left out of section 7 and its shares are of trips with a
  known area.

## Parameters

| Option | Default | Meaning |
|---|---|---|
| `--top` | 10 | rows in the peak-hours and pickup-area tables |
| `--min-trips` | 20 | pickup areas with fewer trips are left out |

## On the sample data

The fixtures have four taxi trips on 1–2 June 2023 (two working days), two of them
outliers. The report runs end to end with `--min-trips 0`. The grid has values only for
Thursday and Friday, because no other weekday occurs. The
[scheduled pipeline](scheduled-pipeline.md) attaches `taxi-demand.md` to each run.

## Tests

`tests/test_analysis_taxi_demand.py` builds July 2025 with the real `dim_date` (so July 4
is a holiday) and `dim_time`. It adds a working-day pattern (8:00 and 17:00 peaks), a
weekend and holiday pattern (22:00), an empty Tuesday, outliers, cash and card trips,
trips without a start time, and an unknown pickup area. Every cell is checked against a
pure-Python reference, rounding half away from zero as SQL does. The tests also check
that the committed notebook is current and that its code gives the same rows.
