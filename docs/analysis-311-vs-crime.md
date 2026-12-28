# Analysis: 311 requests and crime by community area

A SQL analysis notebook over the gold layer. It asks whether community areas with more
311 service requests also have more crime, both across areas and within each area over
time.

```bash
lakehouse analysis 311-vs-crime --db data/lakehouse.duckdb                 # Markdown report
lakehouse analysis 311-vs-crime --db data/lakehouse.duckdb --top 20 --json
lakehouse analysis 311-vs-crime --ipynb notebooks/311_vs_crime_by_community_area.ipynb
```

It uses the same notebook framework as the other [analyses](analysis-crime-trends.md).
The Jupyter notebook is
[`notebooks/311_vs_crime_by_community_area.ipynb`](../notebooks/311_vs_crime_by_community_area.ipynb).

**A correlation describes; it does not explain.** Both counts grow with an area's
population and activity, and residents of some areas report problems more readily than
others. The notebook removes what it can (area size, in section 5) and says what it
cannot.

## Input

- Crimes: [`gold.agg_daily_crime_by_community_area`](gold-aggregates.md).
- Requests: [`gold.fact_service_requests`](gold-facts.md), placed in a community area
  through `gold.dim_location`. Duplicates are left out.
- Names: `gold.dim_community_area`.

## Sections

| # | Cell | What it shows |
|---|---|---|
| 1 | `coverage` | Each dataset's date range, the common period (`overlap`), counts, and rows without an area |
| 2 | `areas` | Crimes and requests per area, requests per crime, and both ranks |
| 3 | `correlation` | Pearson, Pearson on log counts, and Spearman with a 95% interval, across areas; Spearman for violent and property crime |
| 4 | `by_type` | Spearman between crimes and each of the `top` request types, across areas |
| 5 | `within_areas` | The correlation of monthly deviations within areas, with area and month effects removed |

## Method

- **The common period.** Both datasets are cut to the days they share. Otherwise a
  dataset with a longer history would simply have bigger counts everywhere. When they
  share no days, `overlap` is false and nothing is computed. This is the case for the
  sample fixtures, whose crimes end on 1 January 2026 while their requests start on
  2 January.
- **Three measures across areas.** Pearson on raw counts is easily dominated by a few
  large areas. Pearson on `log(1 + count)` damps them. Spearman (rank correlation, with
  average ranks for ties) only asks whether more of one goes with more of the other, and
  is the one to read first.
- **An interval, not a verdict.** `spearman_low` and `spearman_high` come from the Fisher
  z transform: `tanh(atanh(r) ± 1.96 / sqrt(n - 3))`. With 77 areas it is about
  ±0.2 around a moderate correlation. When it contains 0, the data cannot tell a link
  from chance. With fewer than `min_areas` areas nothing is reported. A perfect
  correlation (|r| = 1, within floating-point rounding) has the interval [r, r]; the
  transform is infinite there, and the rounding differs between machines.
- **Request types.** Each type is correlated with crimes across all areas in the
  period, counting areas without that type as zero. This separates types that rise with
  crime from those that do not.
- **Within areas (two-way fixed effects).** Size explains most of any correlation across
  areas. Section 5 uses a panel of areas by complete months, zeros filled in. It
  subtracts each area's mean and each month's mean, adds back the grand mean, and
  correlates the remainders. Removing the month effect matters too: a short or busy month
  raises every area in both datasets at once, which would otherwise look like a link. A
  positive `r` here means that when an area had an unusual month for requests, it tended
  to have an unusual month for crime as well.

## Parameters

| Option | Default | Meaning |
|---|---|---|
| `--min-areas` | 10 | areas needed before a correlation is reported (at least 3) |
| `--top` | 10 | request types compared with crime |
| `--min-requests` | 20 | request types with fewer requests are left out |

## Limits

- There is no population or land area in the lakehouse, so nothing is per resident, and
  the across-area correlation partly measures size.
- Request counts measure reporting, not problems.
- Community areas are large: 77 areas give a coarse picture, and patterns between blocks
  can differ.

## Tests

`tests/test_analysis_311_vs_crime.py` builds 13 areas with crime and request counts that
grow with an area's size, and a request type that falls with it. It adds busier months
in a few areas in both datasets, a partial month, an area with no requests, rows without
an area, duplicates, and datasets with different date ranges. Each measure is checked
against a pure-Python reference: Pearson, average-rank Spearman, the Fisher interval, and
the two-way demeaned within-area correlation. The tests also cover the no-overlap case on
the real fixtures, the committed notebook, and running the notebook's code.
