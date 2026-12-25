"""Notebook: 311 response times by department.

Reads ``gold.fact_service_requests`` (one row per request), not the monthly aggregate:
medians and percentiles cannot be combined across months, and the SLA measure here
needs each request's age. See ``docs/analysis-311-response.md``.
"""

from __future__ import annotations

from lakehouse.analysis.notebook import Notebook, Param, md, sql
from lakehouse.gold.facts import SLA_HOURS

NAME = "311-response"
FACT = "gold.fact_service_requests"

PARAMS = (
    Param("sla_hours", SLA_HOURS, "response-time target in hours"),
    Param("min_requests", 20, "departments and request types with fewer requests are "
          "left out", minimum=0),
    Param("top", 15, "rows in the slowest request types table"),
)

# The analysis time is the newest timestamp in the data, not now, so an old copy of the
# database gives the same answer. Duplicates are calls about a problem already reported:
# they are left out of every measure except the coverage counts.
_BASE = f"""as_of AS (
    SELECT greatest(max(created_at), max(closed_at), max(last_modified_at)) AS t
    FROM {FACT}
),
requests AS (
    SELECT f.*,
           f.status = 'COMPLETED' AND f.resolution_hours IS NOT NULL AS completed_known,
           -- old enough that we know whether it met the target, even if still open
           f.created_at <= as_of.t - to_hours({{sla_hours}})
               AND (f.status = 'OPEN' OR (f.status = 'COMPLETED'
                                          AND f.resolution_hours IS NOT NULL))
               AS sla_eligible,
           f.status = 'COMPLETED' AND f.resolution_hours <= {{sla_hours}} AS within_sla
    FROM {FACT} f, as_of
    WHERE NOT f.is_duplicate AND f.created_at IS NOT NULL
)"""

CELLS = (
    md("""
How long Chicago departments take to complete 311 service requests, from the gold fact
`gold.fact_service_requests`. The target is **{sla_hours} hours**, a reporting
convention of this project rather than an official service level: departments set their
own targets per request type. The analysis time is the newest timestamp in the data.
"""),
    md("""
## 1. Coverage

All requests, duplicates included. A duplicate is a further call about a problem that
was already reported. Duplicates are counted here and left out of every table below, so
the tables measure problems rather than calls.
"""),
    sql("coverage", f"""
SELECT min(created_at) AS first_created, max(created_at) AS last_created,
       greatest(max(created_at), max(closed_at), max(last_modified_at)) AS as_of,
       count(*) AS requests,
       count(*) FILTER (WHERE is_duplicate) AS duplicates,
       count(DISTINCT owner_department) AS departments,
       count(*) FILTER (WHERE NOT is_duplicate AND status = 'OPEN') AS open,
       count(*) FILTER (WHERE NOT is_duplicate AND status = 'COMPLETED') AS completed,
       count(*) FILTER (WHERE NOT is_duplicate AND status = 'CANCELED') AS canceled,
       count(*) FILTER (WHERE NOT is_duplicate AND status = 'UNKNOWN') AS unknown_status
FROM {FACT}
"""),
    md("""
## 2. Departments

Per department:
- **Completion times** (`median_hours`, `p90_hours`, `mean_hours`) cover requests
  completed with a known time. Canceled requests are left out, because closing one is
  not a response.
- **`sla_pct`** counts only requests that are at least {sla_hours} hours old, whether
  they are still open or completed. For those requests the outcome is known: completed
  in time, or not. Open requests in that group count as missed.
- **`naive_sla_pct`** is the share within the target among completed requests only, as
  most dashboards compute it. It ignores everything still open, so it is higher, and
  more so for departments with a large backlog.

Departments with fewer than `min_requests` requests are left out.
"""),
    sql("departments", f"""
WITH {_BASE}
SELECT owner_department AS department,
       count(*) AS requests,
       count(*) FILTER (WHERE status = 'OPEN') AS open,
       round(100.0 * count(*) FILTER (WHERE status = 'CANCELED') / count(*), 1)
           AS canceled_pct,
       count(*) FILTER (WHERE completed_known) AS completed,
       round(quantile_cont(resolution_hours, 0.5) FILTER (WHERE completed_known), 1)
           AS median_hours,
       round(quantile_cont(resolution_hours, 0.9) FILTER (WHERE completed_known), 1)
           AS p90_hours,
       round(avg(resolution_hours) FILTER (WHERE completed_known), 1) AS mean_hours,
       count(*) FILTER (WHERE sla_eligible) AS sla_eligible,
       round(100.0 * count(*) FILTER (WHERE sla_eligible AND within_sla)
             / NULLIF(count(*) FILTER (WHERE sla_eligible), 0), 1) AS sla_pct,
       round(100.0 * count(*) FILTER (WHERE within_sla)
             / NULLIF(count(*) FILTER (WHERE completed_known), 0), 1) AS naive_sla_pct
FROM requests
GROUP BY ALL
HAVING count(*) >= {{min_requests}}
ORDER BY requests DESC, department
"""),
    md("""
## 3. Open backlog

Requests still open at the analysis time, by age. A backlog of old requests explains
a low `sla_pct` better than slow completions do.
"""),
    sql("backlog", f"""
WITH {_BASE},
open_requests AS (
    SELECT owner_department,
           date_diff('second', created_at, as_of.t) / 86400.0 AS age_days
    FROM requests, as_of
    WHERE status = 'OPEN'
)
SELECT owner_department AS department, count(*) AS open,
       count(*) FILTER (WHERE age_days < 3) AS under_3_days,
       count(*) FILTER (WHERE age_days >= 3 AND age_days < 7) AS days_3_to_7,
       count(*) FILTER (WHERE age_days >= 7 AND age_days < 30) AS days_7_to_30,
       count(*) FILTER (WHERE age_days >= 30) AS over_30_days,
       round(quantile_cont(age_days, 0.5), 1) AS median_age_days,
       round(max(age_days), 1) AS oldest_days
FROM open_requests
GROUP BY ALL
ORDER BY open DESC, department
"""),
    md("""
## 4. Month by month

Per department and month the request was created, for departments with at least
`min_requests` requests in total. `sla_pct` uses the same rule as section 2, so the
newest month only counts its requests that are at least {sla_hours} hours old. Its
median is also biased low: the requests that will take longest are still open.
"""),
    sql("monthly", f"""
WITH {_BASE},
big AS (
    SELECT owner_department FROM requests GROUP BY ALL HAVING count(*) >= {{min_requests}}
)
SELECT owner_department AS department,
       strftime(date_trunc('month', created_at), '%Y-%m') AS month,
       count(*) AS requests,
       count(*) FILTER (WHERE completed_known) AS completed,
       round(quantile_cont(resolution_hours, 0.5) FILTER (WHERE completed_known), 1)
           AS median_hours,
       count(*) FILTER (WHERE sla_eligible) AS sla_eligible,
       round(100.0 * count(*) FILTER (WHERE sla_eligible AND within_sla)
             / NULLIF(count(*) FILTER (WHERE sla_eligible), 0), 1) AS sla_pct
FROM requests SEMI JOIN big USING (owner_department)
GROUP BY ALL
ORDER BY department, month
"""),
    md("""
## 5. Slowest request types

Within a department, request types differ far more than departments do: a pothole and
a tree trim are both CDOT. These are the `top` types by median completion time among
those with at least `min_requests` completed requests.
"""),
    sql("slowest_types", f"""
WITH {_BASE}
SELECT owner_department AS department, sr_type AS request_type,
       count(*) FILTER (WHERE completed_known) AS completed,
       round(quantile_cont(resolution_hours, 0.5) FILTER (WHERE completed_known), 1)
           AS median_hours,
       round(quantile_cont(resolution_hours, 0.9) FILTER (WHERE completed_known), 1)
           AS p90_hours,
       round(100.0 * count(*) FILTER (WHERE sla_eligible AND within_sla)
             / NULLIF(count(*) FILTER (WHERE sla_eligible), 0), 1) AS sla_pct
FROM requests
GROUP BY ALL
HAVING count(*) FILTER (WHERE completed_known) >= greatest({{min_requests}}, 1)
ORDER BY median_hours DESC, department, request_type
LIMIT {{top}}
"""),
    md("""
## Reading the results

- Compare `sla_pct` with `naive_sla_pct`: a large gap means the department's completed
  requests look fast because the slow ones are still open.
- Completion time measures when a request was marked complete, which for some types is
  when work was scheduled rather than done.
- Request mix drives department figures; check section 5 before comparing departments.
"""),
)

NOTEBOOK = Notebook(
    name=NAME,
    title="311 response times by department",
    cells=CELLS,
    params=PARAMS,
    requires=(FACT,),
)
