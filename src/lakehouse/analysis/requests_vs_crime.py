"""Notebook: 311 service requests against crime, by community area.

Reads ``gold.agg_daily_crime_by_community_area`` for crimes and
``gold.fact_service_requests`` with ``gold.dim_location`` for 311 requests. See
``docs/analysis-311-vs-crime.md``.
"""

from __future__ import annotations

from lakehouse.analysis.notebook import Notebook, Param, md, sql

NAME = "311-vs-crime"
CRIME = "gold.agg_daily_crime_by_community_area"
SR = "gold.fact_service_requests"

PARAMS = (
    Param("min_areas", 10, "areas needed before a correlation is reported", minimum=3),
    Param("top", 10, "request types compared with crime"),
    Param("min_requests", 20, "request types with fewer requests are left out",
          minimum=0),
)

# Both datasets are cut to the period they share, so a longer history on one side does
# not decide the comparison. Duplicates (repeat calls about one problem) are left out.
# Areas are the 77 community areas; requests and crimes without one are left out.
_BASE = f"""crime_days AS (
    SELECT min(date) AS lo, max(date) AS hi
    FROM {CRIME}
    WHERE date_key <> -1
),
sr AS (
    SELECT CAST(f.created_at AS DATE) AS date, l.community_area, f.sr_type
    FROM {SR} f JOIN gold.dim_location l ON l.location_key = f.location_key
    WHERE NOT f.is_duplicate AND f.created_at IS NOT NULL
),
period AS (
    SELECT greatest(c.lo, s.lo) AS first_day, least(c.hi, s.hi) AS last_day
    FROM crime_days c, (SELECT min(date) AS lo, max(date) AS hi FROM sr) s
),
crimes AS (
    SELECT a.date, a.community_area, a.crimes, a.violent_crimes, a.property_crimes
    FROM {CRIME} a, period p
    WHERE a.community_area_key <> -1 AND a.date BETWEEN p.first_day AND p.last_day
),
requests AS (
    SELECT sr.* FROM sr, period p
    WHERE sr.community_area IS NOT NULL AND sr.date BETWEEN p.first_day AND p.last_day
),
areas AS (
    SELECT community_area,
           coalesce(c.crimes, 0) AS crimes, coalesce(c.violent, 0) AS violent,
           coalesce(c.property, 0) AS property, coalesce(r.requests, 0) AS requests
    FROM (SELECT community_area, sum(crimes) AS crimes, sum(violent_crimes) AS violent,
                 sum(property_crimes) AS property
          FROM crimes GROUP BY ALL) c
    FULL JOIN (SELECT community_area, count(*) AS requests FROM requests GROUP BY ALL) r
        USING (community_area)
)"""

# Spearman's rho is Pearson's r on ranks; ties get their average rank.
def _avg_rank(col: str, partition: str = "") -> str:
    over = f"PARTITION BY {partition} " if partition else ""
    by = f"{partition}, {col}" if partition else col
    return (f"rank() OVER ({over}ORDER BY {col})\n"
            f"             + (count(*) OVER (PARTITION BY {by}) - 1) / 2.0")


# An approximate 95% interval for a correlation r from n pairs (Fisher z), as the
# columns ci_low and ci_high. A perfect correlation (|r| within 1e-9 of 1, which is how it
# comes out of floating point, on either side of 1) has the interval [r, r]; with n <= 3
# there is none.
def _fisher(r: str, n: str) -> str:
    edge = f"abs({r}) >= 1 - 1e-9"
    z = f"0.5 * ln((1 + {r}) / (1 - {r}))"
    hw = f"1.96 / sqrt({n} - 3)"
    return (f"CASE WHEN {n} <= 3 THEN NULL\n"
            f"                WHEN {edge} THEN sign({r})\n"
            f"                ELSE tanh({z}\n"
            f"                          - {hw}) END AS ci_low,\n"
            f"           CASE WHEN {n} <= 3 THEN NULL\n"
            f"                WHEN {edge} THEN sign({r})\n"
            f"                ELSE tanh({z}\n"
            f"                          + {hw}) END AS ci_high")


CELLS = (
    md("""
Do community areas with more 311 service requests also have more crime? Crimes come
from `gold.agg_daily_crime_by_community_area`; requests from `gold.fact_service_requests`
(duplicates left out), placed in a community area through `gold.dim_location`. A
correlation here **describes** how the two go together. It does not mean one causes the
other: both grow with an area's population and activity, and residents of some areas
report problems more readily than others. Section 5 removes the effect of area size.
"""),
    md("""
## 1. Coverage and common period

Both datasets are cut to the days they share, so a longer history on one side does not
weigh in the comparison. `overlap` is false when they share no days, and then nothing
below can be computed. Rows without a community area are counted here and left out
below.
"""),
    sql("coverage", f"""
WITH {_BASE}
SELECT (SELECT lo FROM crime_days) AS crime_first_day,
       (SELECT hi FROM crime_days) AS crime_last_day,
       (SELECT min(date) FROM sr) AS requests_first_day,
       (SELECT max(date) FROM sr) AS requests_last_day,
       p.first_day, p.last_day, p.last_day >= p.first_day AS overlap,
       greatest(date_diff('day', p.first_day, p.last_day) + 1, 0) AS days,
       (SELECT coalesce(sum(crimes), 0) FROM crimes) AS crimes,
       (SELECT coalesce(sum(a.crimes), 0) FROM {CRIME} a
        WHERE a.community_area_key = -1 AND a.date BETWEEN p.first_day AND p.last_day)
           AS crimes_without_area,
       (SELECT count(*) FROM requests) AS requests,
       (SELECT count(*) FROM sr WHERE sr.community_area IS NULL
        AND sr.date BETWEEN p.first_day AND p.last_day) AS requests_without_area,
       (SELECT count(*) FROM areas) AS areas
FROM period p
"""),
    md("""
## 2. Areas side by side

Every community area with at least one crime or request in the period. The ranks (1 is
the highest) are what the rank correlation in section 3 compares.
"""),
    sql("areas", f"""
WITH {_BASE}
SELECT a.community_area, n.name AS area, a.crimes, a.requests,
       round(a.requests / NULLIF(a.crimes, 0), 2) AS requests_per_crime,
       rank() OVER (ORDER BY a.crimes DESC) AS crime_rank,
       rank() OVER (ORDER BY a.requests DESC) AS request_rank
FROM areas a
LEFT JOIN gold.dim_community_area n ON n.community_area = a.community_area
ORDER BY a.crimes DESC, a.requests DESC, a.community_area
"""),
    md("""
## 3. Correlation across areas

Three measures over the areas of section 2:
- `pearson` is the linear correlation of the counts. A few very large areas can
  dominate it.
- `pearson_log` uses log(1 + count), which damps those large areas.
- `spearman` is the correlation of the ranks. It asks only whether areas with more of
  one have more of the other, and is the most robust of the three.

`spearman_low` and `spearman_high` give an approximate 95% interval (Fisher z). When it
contains 0, the data cannot tell a link from chance. With fewer than `min_areas` areas,
nothing is reported.
"""),
    sql("correlation", f"""
WITH {_BASE},
ranked AS (
    SELECT *,
           {_avg_rank("crimes")} AS crime_rank,
           {_avg_rank("requests")} AS request_rank,
           {_avg_rank("violent")} AS violent_rank,
           {_avg_rank("property")} AS property_rank
    FROM areas
),
stats AS (
    SELECT count(*) AS n, count(*) >= {{min_areas}} AS enough,
           corr(crimes, requests) AS pearson,
           corr(ln(1 + crimes), ln(1 + requests)) AS pearson_log,
           corr(crime_rank, request_rank) AS spearman,
           corr(violent_rank, request_rank) AS spearman_violent,
           corr(property_rank, request_rank) AS spearman_property
    FROM ranked
),
fisher AS (
    SELECT *,
           {_fisher("spearman", "n")}
    FROM stats
)
SELECT n AS areas,
       CASE WHEN enough THEN round(pearson, 2) END AS pearson,
       CASE WHEN enough THEN round(pearson_log, 2) END AS pearson_log,
       CASE WHEN enough THEN round(spearman, 2) END AS spearman,
       CASE WHEN enough THEN round(ci_low, 2) END AS spearman_low,
       CASE WHEN enough THEN round(ci_high, 2) END AS spearman_high,
       CASE WHEN enough THEN round(spearman_violent, 2) END AS spearman_violent,
       CASE WHEN enough THEN round(spearman_property, 2) END AS spearman_property
FROM fisher
"""),
    md("""
## 4. By request type

Different requests point at different things: graffiti and abandoned buildings are
often read as signs of disorder, while potholes are not. For the `top` request types
(with at least `min_requests` requests), this gives the rank correlation between that
type's count and crimes across areas. Areas with crimes but none of that type count as
zero.
"""),
    sql("by_type", f"""
WITH {_BASE},
types AS (
    SELECT sr_type, count(*) AS requests FROM requests GROUP BY ALL
    HAVING count(*) >= greatest({{min_requests}}, 1)
    ORDER BY requests DESC, sr_type LIMIT {{top}}
),
type_counts AS (
    SELECT sr_type, community_area, count(*) AS n FROM requests GROUP BY ALL
),
grid AS (
    SELECT t.sr_type, a.community_area, a.crimes, coalesce(tc.n, 0) AS n
    FROM types t CROSS JOIN areas a
    LEFT JOIN type_counts tc
        ON tc.sr_type = t.sr_type AND tc.community_area = a.community_area
),
ranked AS (
    SELECT sr_type, crimes, n,
           {_avg_rank("crimes", "sr_type")} AS crime_rank,
           {_avg_rank("n", "sr_type")} AS type_rank
    FROM grid
),
stats AS (
    SELECT sr_type, sum(n) AS requests, count(*) AS areas,
           count(*) FILTER (WHERE n > 0) AS areas_with_type,
           corr(crime_rank, type_rank) AS spearman
    FROM ranked GROUP BY sr_type
),
fisher AS (
    SELECT *, areas >= {{min_areas}} AS enough,
           {_fisher("spearman", "areas")}
    FROM stats
)
SELECT sr_type AS request_type, requests, areas, areas_with_type,
       CASE WHEN enough THEN round(spearman, 2) END AS spearman,
       CASE WHEN enough THEN round(ci_low, 2) END AS spearman_low,
       CASE WHEN enough THEN round(ci_high, 2) END AS spearman_high
FROM fisher
ORDER BY spearman DESC NULLS LAST, requests DESC, request_type
"""),
    md("""
## 5. Within areas, over time

Section 3 compares big areas with small ones, so part of any link is just size. Here
each area is compared **with itself**: monthly counts per area, over the complete months
of the period, with zeros filled in. The area's own average is removed, and so is each
month's citywide level. A short or busy month, which raises every area at once, then does
not count as a link either. `r` is the correlation of what is left. A positive `r` means
that in months when an area had more requests than usual, it also tended to have more
crime than usual.
"""),
    sql("within_areas", f"""
WITH {_BASE},
months AS (
    SELECT CAST(m AS DATE) AS month
    FROM period p,
         unnest(generate_series(date_trunc('month', p.first_day),
                                date_trunc('month', p.last_day), INTERVAL 1 MONTH)) t(m)
    WHERE CAST(m AS DATE) >= p.first_day AND last_day(CAST(m AS DATE)) <= p.last_day
),
monthly_crimes AS (
    SELECT community_area, CAST(date_trunc('month', date) AS DATE) AS month,
           sum(crimes) AS crimes
    FROM crimes GROUP BY ALL
),
monthly_requests AS (
    SELECT community_area, CAST(date_trunc('month', date) AS DATE) AS month,
           count(*) AS requests
    FROM requests GROUP BY ALL
),
panel AS (
    SELECT a.community_area, m.month, coalesce(c.crimes, 0) AS crimes,
           coalesce(r.requests, 0) AS requests
    FROM areas a CROSS JOIN months m
    LEFT JOIN monthly_crimes c
        ON c.community_area = a.community_area AND c.month = m.month
    LEFT JOIN monthly_requests r
        ON r.community_area = a.community_area AND r.month = m.month
),
resid AS (
    SELECT crimes - avg(crimes) OVER (PARTITION BY community_area)
                  - avg(crimes) OVER (PARTITION BY month) + avg(crimes) OVER () AS c,
           requests - avg(requests) OVER (PARTITION BY community_area)
                    - avg(requests) OVER (PARTITION BY month) + avg(requests) OVER () AS r
    FROM panel
)
SELECT (SELECT count(*) FROM months) AS complete_months,
       (SELECT count(*) FROM areas) AS areas,
       count(*) AS area_months,
       CASE WHEN (SELECT count(*) FROM months) >= 2
             AND (SELECT count(*) FROM areas) >= {{min_areas}}
            THEN round(corr(c, r), 2) END AS r
FROM resid
"""),
    md("""
## Reading the results

- A strong area-level correlation (section 3) with a weak within-area one (section 5) is
  the usual pattern: busy areas have more of everything, but a month with more requests
  is not a month with more crime.
- Request counts measure reporting, not problems: an area with fewer requests may have
  fewer problems, or residents who call less.
- There is no population or area size in the lakehouse yet, so nothing here is per
  resident.
"""),
)

NOTEBOOK = Notebook(
    name=NAME,
    title="311 requests and crime by community area",
    cells=CELLS,
    params=PARAMS,
    requires=(CRIME, SR, "gold.dim_location", "gold.dim_community_area"),
)
