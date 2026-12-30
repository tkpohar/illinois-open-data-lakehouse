# Dashboard

`lakehouse dashboard` writes one static HTML page with the headline numbers of the
lakehouse: what is in gold, how the last pipeline run went, whether the data-quality
checks pass, and the main charts from the analysis notebooks.

```bash
lakehouse run --fixtures                 # build the lakehouse
lakehouse dq --gold --record             # optional: store check results for the tile
lakehouse dashboard                      # -> data/reports/dashboard.html
lakehouse dashboard --db other.duckdb --out site/index.html --title "Chicago"
```

The scheduled pipeline builds it on every run and uploads it as `dashboard.html` in the
`pipeline-run` artifact ([scheduled pipeline](scheduled-pipeline.md)).

## Why a static page, not Streamlit

The roadmap allowed either. A static file fits the rest of the project:

- **Nothing to run or host.** It opens from disk, from a CI artifact or from any static
  host (GitHub Pages, S3). Streamlit needs a running Python server and a port.
- **No new dependency.** It is built with the standard library and the notebooks the
  project already has; the `[dev]` install is unchanged.
- **Reviewable and testable.** The page is a string; the tests parse it, check that every
  figure equals the notebook's result and that data is escaped.
- **Safe to share.** No JavaScript and no external assets (inline CSS and SVG only), like
  the [data-quality report](dq-report.md). Every value from the data is HTML-escaped.

What it gives up is interactivity beyond hover: there are no filters or date pickers. To
look at another period or parameter, run the notebook (`lakehouse analysis …`) or open
it in Jupyter.

## One source of numbers

The dashboard has no SQL of its own. The headline tiles are KPIs from the
[metrics layer](metrics.md), so they are the numbers `lakehouse metrics` prints. The
charts and tables come from the four analysis notebooks, so they are always the numbers
in the matching report
([crime trends](analysis-crime-trends.md), [311 response](analysis-311-response.md),
[taxi demand](analysis-taxi-demand.md), [311 vs crime](analysis-311-vs-crime.md)), and a
fix to a notebook fixes both. The notebooks run with their defaults, except the 311
departments table, which keeps small departments (`min_requests=0`) and shows the ten
largest.

The database is opened **read-only**, so the dashboard can be built while nothing else
writes, and never changes the lakehouse.

## What is on the page

The headline tiles are KPIs from the [semantic metrics layer](metrics.md), defined in
[KPI definitions](kpis.md): crimes and crimes per day (`crimes`, `crimes_per_day`), 311
requests, open requests and the on-time rate (`service_requests`, `sr_open_requests`,
`sr_on_time_pct`), and taxi trips, trips per day and the median fare (`taxi_trips`,
`taxi_trips_per_day`, `taxi_median_fare`). The charts come from the notebooks.

| Section | Shows | From |
|---|---|---|
| Tiles | crimes, 311 requests (open, on time), taxi trips (per day, median fare) | the metrics layer (`lakehouse.metrics`) |
| Tiles | last pipeline run: status, finish time, duration, trigger | `ops.pipeline_runs` ([run history](run-history.md)) |
| Tiles | data-quality checks: failing, warning or all passing | latest result per check in `quality.results` ([results](dq-results.md)) |
| Crime | crimes per month (bar chart), busiest areas, areas with a clear change | `crime-trends`: `monthly`, `top_areas`, `period_change` |
| 311 | share completed within the target, two ways, for the largest departments | `311-response`: `departments` |
| Taxi | trips per day by hour and weekday (heatmap); share of the day's trips by hour, working days against other days (lines) | `taxi-demand`: `week_grid`, `hours` |
| 311 vs crime | rank correlation across areas with its 95% interval; within-area correlation | `311-vs-crime`: `correlation`, `within_areas` |

A section whose gold tables are missing says so ("Not available: …") instead of failing
the page, and the CLI logs a warning per empty section. A database without
`ops.pipeline_runs` or `quality.results` shows "not recorded" / "none recorded".

## Reading the charts

- **Partial months** (the first and last month of the data, when not every day is
  present) are drawn as outlines, so a short month does not look like a drop.
- The **311 chart** has two bars per department. The first counts open requests older than
  the target as missed; the second only looks at completed requests, as many dashboards
  do. A gap between the two is a backlog the second number hides
  ([why](analysis-311-response.md)).
- The **heatmap** uses one blue ramp in seven steps from zero to the busiest hour; grey
  is no trips. Weekdays the data never covers have no cells.
- The **line chart** compares shares, not counts, so working days and weekends sit on
  one axis even though there are more working days.
- Every bar, cell and point has a tooltip with its exact value (hover, or long-press on
  touch screens), and every chart has a **Table view** with the numbers behind it.

## Design

Colours follow a validated palette: series colours checked for colour-vision deficiency
and contrast, a single-hue sequential ramp, and status colours (green, amber, red) that
always come with an icon and a word, never colour alone. The page follows the system
light or dark setting (`prefers-color-scheme`); dark mode has its own steps of the same
ramps rather than an inverted page. Bars are at most 24px thick with a rounded end, axes
start at zero, and there is one axis per chart.

## Code

`src/lakehouse/dashboard.py`: `build(con)` returns the HTML and the notebook results
behind it; `write(db, out)` opens the database read-only and writes the file. The chart
helpers (`column_chart`, `heatmap`, `line_chart`, `paired_bars`, `table`) take plain
values, so they can be reused for other pages. Tests: `tests/test_dashboard.py`.
