# Analysis: crime trends by community area

A SQL analysis notebook over the gold layer. It answers four questions about each
Chicago community area: how much crime, which areas are busiest now, which are rising or
falling, and which have a steady trend over months.

```bash
lakehouse run --fixtures --db lh.duckdb
lakehouse analysis crime-trends --db lh.duckdb                     # Markdown report to stdout
lakehouse analysis crime-trends --db lh.duckdb --out reports/crime-trends.md
lakehouse analysis crime-trends --db lh.duckdb --window-days 14 --top 5 --no-sql
lakehouse analysis crime-trends --db lh.duckdb --json              # results as JSON
lakehouse analysis crime-trends --ipynb notebooks/crime_trends_by_community_area.ipynb
```

The same definition (`lakehouse.analysis.crime_trends`) produces:
- the **Markdown report**, with each SQL cell, its result table and the explanations;
- the **JSON results**, one list of rows per SQL cell;
- the **Jupyter notebook** in
  [`notebooks/crime_trends_by_community_area.ipynb`](../notebooks/crime_trends_by_community_area.ipynb).
  It has no outputs; run it to see the results.

## Input

Only [`gold.agg_daily_crime_by_community_area`](gold-aggregates.md): one row per day and
area with at least one crime. A missing row is a zero, and every query fills those
zeros in where it matters (months with no crimes, areas with no crimes in a month).

The **analysis date** is the last day in the data, not today. The same database
therefore gives the same answer whenever it is analysed.

## Sections

| # | Cell | Question | Method |
|---|---|---|---|
| 1 | `coverage` | What does the data cover? | date range, areas, totals, crimes without an area or a date (the `-1` members) |
| 2 | `monthly` | How does the city change month to month? | every month in the range, zeros filled in; change and % change only between **complete** months; violent share and arrest rate recomputed from the sums |
| 3 | `top_areas` | Which areas are busiest now? | crimes in the trailing `window_days` window; share of the city, violent, property and domestic shares, arrest rate |
| 4 | `period_change` | Which areas are rising or falling? | last window against the previous one; `z = (cur - prev) / sqrt(cur + prev)`; `rising` / `falling` only when `abs(z) >= 2` |
| 5 | `monthly_trend` | Which areas have a steady trend? | least-squares slope over complete months (`regr_slope`), the slope as % of the monthly mean, and `r2` for how well a line fits |

### Why these methods

- **Partial months**: the first and last month of the data are usually incomplete. A
  half month compared with a full one looks like a 50% drop, so those months are marked
  `complete = false`. Changes are not computed for them, and they are left out of the
  slopes.
- **Noise in small counts**: an area going from 2 crimes to 4 is "+100%" but means
  nothing. For counts, the variance is about the count itself (Poisson), so the
  difference of two windows has a standard error of about `sqrt(cur + prev)`. A change
  of at least two standard errors is called a change; anything else is `no clear
  change`. Areas below `min_crimes` are left out entirely.
- **Coverage of the windows**: when the data starts inside the previous window, that
  window looks quiet and every area looks like it is rising. `full_coverage = false`
  marks this.
- **Rates are recomputed**: the aggregate's `arrest_rate_pct` is per row; averaging it
  would weight a day with one crime the same as a day with fifty. Every rate here is
  `sum / sum`.
- **Counts, not rates per resident**: areas differ in population and size, so the
  ranking mostly shows how big an area is. Sections 4 and 5 compare each area with
  itself.

## Parameters

| Option | Default | Meaning |
|---|---|---|
| `--window-days` | 28 | length of the recent window and the window before it |
| `--min-crimes` | 20 | areas with fewer crimes are left out of sections 4 and 5 |
| `--top` | 10 | areas in the ranking |
| `--min-months` | 3 | complete months needed for a slope |

Parameters are integers and are checked before they are put into the SQL. The SQL never
contains free text from the command line.

## On the sample data

The fixtures hold five crimes over three days (30 December 2025 – 1 January 2026), so
the report runs end to end but shows no trends: both months are partial, and no area
reaches `min_crimes` (use `--min-crimes 0` to see the tables filled). The
[scheduled pipeline](scheduled-pipeline.md) attaches `crime-trends.md` to each run's
artifact in this way. Against live data, run it on the production database:

```bash
lakehouse --profile prod analysis crime-trends --out reports/crime-trends.md
```

## Using the notebook

```bash
pip install jupyterlab
jupyter lab notebooks/crime_trends_by_community_area.ipynb
```

The first code cell opens the database read-only (`DB = "data/lakehouse.duckdb"`; change
it to your database) and sets the parameters. Each SQL cell is a `con.sql(...)` relation,
which Jupyter shows as a table; call `.df()` on one for a pandas DataFrame, if pandas is
installed.

The notebook is generated: edit `src/lakehouse/analysis/crime_trends.py` and regenerate
it with `lakehouse analysis crime-trends --ipynb PATH`. CI fails when the committed copy
is stale. Tests check every cell against a pure-Python reference on synthetic data with
known trends, and run the notebook's code cells to confirm they give the same rows
(`tests/test_analysis_crime_trends.py`).

## Adding a notebook

A notebook is a `lakehouse.analysis.notebook.Notebook`: a name, a title, cells made with
`md(...)` and `sql(name, ...)`, integer `Param`s and the tables it `requires`. Register
it in `lakehouse.analysis.NOTEBOOKS`; `lakehouse analysis NAME` then runs it and
exports it, and the CLI gets an option for each parameter.
