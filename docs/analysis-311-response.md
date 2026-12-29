# Analysis: 311 response times by department

A SQL analysis notebook over the gold layer. It asks how long each City department takes
to complete 311 service requests, and how often it does so within a target, by default
**72 hours**. That target is a reporting convention of this project, not an official
service level: departments set their own targets per request type.

```bash
lakehouse run --fixtures --db lh.duckdb
lakehouse analysis 311-response --db lh.duckdb --min-requests 0      # Markdown report
lakehouse analysis 311-response --db lh.duckdb --sla-hours 168 --out reports/311-response.md
lakehouse analysis 311-response --db lh.duckdb --json
lakehouse analysis 311-response --ipynb notebooks/311_response_by_department.ipynb
```

It is built with the same notebook framework as the
[crime-trends analysis](analysis-crime-trends.md): one definition
(`lakehouse.analysis.service_response`) gives the report, the JSON and the Jupyter
notebook
[`notebooks/311_response_by_department.ipynb`](../notebooks/311_response_by_department.ipynb).

## Input

[`gold.fact_service_requests`](gold-facts.md), one row per request. The monthly
aggregate `gold.agg_311_sla_by_department` is not used: medians and percentiles of
different months cannot be combined, and the measure below needs each request's age.

The **analysis time** is the newest timestamp in the data (created, closed or last
modified), not now.

## Sections

| # | Cell | Question |
|---|---|---|
| 1 | `coverage` | How many requests, duplicates, departments; how many are open, completed, canceled |
| 2 | `departments` | Completion times (median, p90, mean), the share within the target, and the naive share for comparison |
| 3 | `backlog` | Open requests by age: under 3 days, 3–7, 7–30, over 30; median and oldest age |
| 4 | `monthly` | The same measures per department and month created |
| 5 | `slowest_types` | Request types with the longest median completion time |

## Measuring response time correctly

**Open requests are not fast requests.** A request that is still open has no
completion time. Most dashboards compute "% within target" over completed requests
only, which ignores the slowest requests precisely because they are not done yet. A
department with a large backlog then looks better than one that clears everything.

The notebook therefore uses requests whose outcome is **known**:

- A request created at least `sla_hours` before the analysis time has either been
  completed within the target or not. If it is still open, it missed the target. These
  requests are counted in `sla_eligible`.
- `sla_pct` = completed within the target / `sla_eligible`.
- `naive_sla_pct` = completed within the target / completed. It is shown next to
  `sla_pct` so the gap is visible. In the tests, a department that completes half its
  requests in 20 hours and leaves the other half open scores 100% naively and under 60%
  here.

Other choices:

- **Duplicates** (further calls about a problem already reported) are counted in the
  coverage section and left out everywhere else, so the measures are per problem, not
  per call.
- **Canceled requests** are left out of completion times and of the target measure:
  closing one is not a response. Their share is shown as `canceled_pct`.
- **Completed with an unknown time** (closed before created in the source) and
  **UNKNOWN status** are left out of the time and target measures.
- **The newest month** only counts its requests old enough to be judged, and its median
  completion time is biased low because its slow requests are still open. Section 4
  says so.
- **Medians and p90** describe the typical and the slow tail better than the mean, which
  a few requests open for months can dominate.

## Parameters

| Option | Default | Meaning |
|---|---|---|
| `--sla-hours` | 72 | target in hours (the fact table's `resolved_within_sla_count` is fixed at 72; this notebook computes from `resolution_hours`, so any target works) |
| `--min-requests` | 20 | departments and request types with fewer requests are left out |
| `--top` | 15 | rows in the slowest request types table |

Options of other notebooks (e.g. `--min-crimes`) are rejected.

## On the sample data

The fixtures have four requests: one completed in 54.5 hours, one canceled, one open and
one duplicate. The report runs end to end with `--min-requests 0`. The open request is
younger than 72 hours, so it is not yet counted against the target. The
[scheduled pipeline](scheduled-pipeline.md) attaches `311-response.md` to each run.

## Tests

`tests/test_analysis_311_response.py` builds synthetic requests with known behaviour: a
fast department, one with a backlog, a slow one with quick cancellations, a tiny one,
duplicates with extreme values, unknown times and statuses, and a request with no
creation time. It then checks every measure against a pure-Python reference (including
the percentile interpolation), checks that the committed notebook is current, and checks
that running the notebook's code gives the same rows.

The overall on-time rate is defined as the KPI `sr_on_time_pct`, and the gold
aggregate's resolved-only rate as `sr_resolved_on_time_pct`, in
[KPI definitions](kpis.md).
