# Semantic metrics layer

`lakehouse.metrics` defines every KPI of the lakehouse once. The
[KPI definitions](kpis.md) say what each number means; this module is where it is
computed. Every consumer asks it for a metric by id instead of writing its own SQL:

| Consumer | How it uses the layer |
|---|---|
| `lakehouse metrics` | prints any metric, for a period, broken down by dimensions |
| [dashboard](dashboard.md) | the headline tiles (crimes, 311 requests, open requests, on-time rate, taxi trips, fares) |
| `docs/kpis.md` | its index and every reference query are generated (`lakehouse docs kpis`) |
| tests | `tests/test_kpis.py` checks the generated queries against the notebooks, the gold aggregates and hand-built data |

A change to a metric therefore changes the dashboard, the CLI and the document
together, and CI fails if the document was not regenerated.

## Using it

```bash
lakehouse metrics --list                       # ids, units, dimensions
lakehouse metrics                              # every KPI, whole history
lakehouse metrics sr_on_time_pct sr_resolved_on_time_pct --by department
lakehouse metrics crimes crimes_per_day --by month --from 2025-01-01 --to 2025-12-31
lakehouse metrics taxi_median_fare --by hour --json
lakehouse metrics sr_on_time_pct --by month --sql   # the query, without running it
```

Without metric ids, the command shows every metric that supports the options given:
`--by department` shows the 311 metrics, and a period leaves out the two operations
metrics, which are not measured over dates. Naming a metric that cannot do what was
asked is an error (exit 2). A metric whose tables are missing is shown as *not
available* with a warning; the database is opened read-only.

From Python:

```python
from datetime import date
from lakehouse import metrics

metrics.value(con, "sr_on_time_pct")                                  # one number
metrics.value(con, "crimes", date(2026, 1, 1), date(2026, 1, 31))     # a period
metrics.query(con, "crimes", by=["community_area"])                   # rows
metrics.format_value("sr_on_time_pct", 87.25)                         # '87.3%'
metrics.get("crimes").sql(by=["month"])                               # the SQL
```

Values are unrounded (`int` for counts, `float` otherwise, `None` when there is nothing
to measure); `format_value` applies the display rounding of the KPI conventions.

## How a metric is defined

```python
Metric("arrest_rate_pct", "Arrest rate", "Crime", "%", "context",
       "gold.fact_crime_incidents", _CRIMES,
       "100.0 * sum(arrest_count) / nullif(sum(incident_count), 0)", _CRIME_DIMS)
```

- **Base query**: one row per grain (an incident, a request, a trip), with a `day`
  column for the period, a column per dimension (joined from the dimension tables, with
  unknown members as `Unknown`) and the inputs of the value. Metrics on the same fact
  share a base, so their breakdowns line up.
- **Value**: one aggregate expression over the base rows. Because it is an aggregate, the
  same expression gives the total, a value per month or per area, or a value for any
  period, with rates recomputed from the sums of each group rather than averaged.
- **Dimensions**: the base columns it can be broken down by.

The generated query is always the same shape:

```sql
WITH base AS (
    <base query>
)
SELECT <dimensions>, <value> AS value
FROM base
WHERE day >= DATE '<from>' AND day <= DATE '<to>'
GROUP BY <dimensions>
ORDER BY <dimensions>
```

Dates are validated as dates before they are written into the query; metric ids and
dimensions are checked against the definitions, so nothing from the command line reaches
the SQL as text.

## Dimensions

| Fact | Dimensions |
|---|---|
| Crimes (`gold.fact_crime_incidents`) | `month`, `community_area`, `crime_category`, `primary_type` |
| Violent share (`gold.agg_daily_crime_by_community_area`) | `month`, `community_area` |
| 311 (`gold.fact_service_requests`) | `month`, `department`, `request_type`, `community_area` |
| Taxi (`gold.fact_taxi_trips`) | `month`, `hour`, `company`, `payment_type`, `pickup_area` (not `hour` for trips per day) |
| Pipeline runs (`ops.pipeline_runs`) | `pipeline`, `trigger` |
| Check results (`quality.results`) | `check_type`, `target` |

## Periods and per-day metrics

A period filters rows on their `day`: when the crime occurred, the request was created,
the trip started. Rows without one are counted in totals over the whole history and
left out of any period.

The two *per day* metrics (`crimes_per_day`, `taxi_trips_per_day`) divide by calendar
days, quiet days included:

- with a period (`--from` and `--to`), by the days of the period;
- without one, by the days from the first to the last row;
- broken down by month, each month by its own days within that range, so a half-covered
  first month is not diluted by days it does not have;
- broken down by anything else, every group by the same days, so an area with crimes on
  only some days is not inflated.

The two operations metrics are measured over a window that is not a date range (the
last 30 pipeline runs; each check's latest result), so they refuse a period.

## Adding or changing a metric

See [Changing a KPI](kpis.md#changing-a-kpi): change the `Metric`, run
`lakehouse docs kpis`, update the prose of its entry, and add tests with known answers
(`tests/test_metrics.py` for the layer, `tests/test_kpis.py` for the definition).
