"""Notebook: crime trends by community area.

Reads ``gold.agg_daily_crime_by_community_area`` only (one row per day and area with at
least one crime; a missing row means zero). See ``docs/analysis-crime-trends.md``.
"""

from __future__ import annotations

from lakehouse.analysis.notebook import Notebook, Param, md, sql

NAME = "crime-trends"
AGG = "gold.agg_daily_crime_by_community_area"

PARAMS = (
    Param("window_days", 28, "length of the recent and the previous window, in days"),
    Param("min_crimes", 20, "areas with fewer crimes are left out of trend tables",
          minimum=0),
    Param("top", 10, "areas in the ranking"),
    Param("min_months", 3, "complete months needed to fit a monthly trend", minimum=2),
)

# The analysis date is the last day with data, not today, so the notebook gives the
# same answer on an old copy of the database.
_AS_OF = f"""as_of AS (
    SELECT max(date) AS d, min(date) AS first_day
    FROM {AGG}
    WHERE date_key <> -1
)"""

CELLS = (
    md("""
Crime trends per Chicago community area, from the gold aggregate
`gold.agg_daily_crime_by_community_area`. Counts are crimes, not rates: areas differ in
population and size, so compare an area with **itself over time** rather than with
other areas. The analysis date is the **last day in the data**, so results do not
depend on when the notebook is run.
"""),
    md("""
## 1. Coverage

What the data covers. Crimes without a community area or a date are kept in gold on
the unknown member (`-1`); they count in the totals but not in the per-area tables.
"""),
    sql("coverage", f"""
SELECT min(date) FILTER (WHERE date_key <> -1) AS first_day,
       max(date) FILTER (WHERE date_key <> -1) AS last_day,
       count(DISTINCT date) AS days_with_crimes,
       count(DISTINCT community_area_key) FILTER (WHERE community_area_key <> -1) AS areas,
       coalesce(sum(crimes), 0) AS crimes,
       coalesce(sum(crimes) FILTER (WHERE community_area_key = -1), 0) AS crimes_without_area,
       coalesce(sum(crimes) FILTER (WHERE date_key = -1), 0) AS crimes_without_date
FROM {AGG}
"""),
    md("""
## 2. Citywide, month by month

Every month between the first and the last day, including months with no crimes.
`complete` is false for a first or last month the data covers only in part; its count
is not comparable with full months, and the change from or to it is left empty.
"""),
    sql("monthly", f"""
WITH {_AS_OF},
months AS (
    SELECT CAST(m AS DATE) AS month
    FROM as_of, unnest(generate_series(date_trunc('month', first_day),
                                       date_trunc('month', d), INTERVAL 1 MONTH)) AS t(m)
),
counts AS (
    SELECT CAST(date_trunc('month', date) AS DATE) AS month, sum(crimes) AS crimes,
           sum(violent_crimes) AS violent, sum(arrests) AS arrests
    FROM {AGG} WHERE date_key <> -1 GROUP BY 1
),
filled AS (
    SELECT months.month, coalesce(crimes, 0) AS crimes, coalesce(violent, 0) AS violent,
           coalesce(arrests, 0) AS arrests,
           months.month >= as_of.first_day AND last_day(months.month) <= as_of.d AS complete
    FROM months LEFT JOIN counts USING (month), as_of
)
SELECT strftime(month, '%Y-%m') AS month, crimes,
       CASE WHEN complete AND lag(complete) OVER w
            THEN crimes - lag(crimes) OVER w END AS change,
       CASE WHEN complete AND lag(complete) OVER w
            THEN round(100.0 * (crimes - lag(crimes) OVER w)
                       / NULLIF(lag(crimes) OVER w, 0), 1) END AS change_pct,
       round(100.0 * violent / NULLIF(crimes, 0), 1) AS violent_pct,
       round(100.0 * arrests / NULLIF(crimes, 0), 1) AS arrest_rate_pct,
       complete
FROM filled
WINDOW w AS (ORDER BY month)
ORDER BY month
"""),
    md("""
## 3. Busiest areas in the last {window_days} days

The `top` areas by crimes in the trailing window ending on the last day. Shares and
rates are recomputed from the sums; the per-row `arrest_rate_pct` of the aggregate
must not be averaged.
"""),
    sql("top_areas", f"""
WITH {_AS_OF},
recent AS (
    SELECT community_area, community_area_name, sum(crimes) AS crimes,
           sum(violent_crimes) AS violent, sum(property_crimes) AS property,
           sum(domestic_crimes) AS domestic, sum(arrests) AS arrests
    FROM {AGG}, as_of
    WHERE community_area_key <> -1 AND date > as_of.d - {{window_days}} AND date <= as_of.d
    GROUP BY ALL
)
SELECT rank() OVER (ORDER BY crimes DESC) AS rank, community_area,
       community_area_name AS area, crimes,
       round(100.0 * crimes / sum(crimes) OVER (), 1) AS share_pct,
       round(100.0 * violent / crimes, 1) AS violent_pct,
       round(100.0 * property / crimes, 1) AS property_pct,
       round(100.0 * domestic / crimes, 1) AS domestic_pct,
       round(100.0 * arrests / crimes, 1) AS arrest_rate_pct
FROM recent
ORDER BY crimes DESC, community_area
LIMIT {{top}}
"""),
    md("""
## 4. Rising and falling areas

The last {window_days} days against the {window_days} days before, per area. With
small counts, percentage changes are mostly noise. `z` is the change divided by its
standard error under a Poisson model, `(current - previous) / sqrt(current +
previous)`. Only `|z| >= 2` is called `rising` or `falling`; anything less is `no clear
change`. Areas with fewer than `min_crimes` crimes over both windows are left out.
`full_coverage` is false when the data starts inside the previous window, which makes
that window look quieter than it was.
"""),
    sql("period_change", f"""
WITH {_AS_OF},
per_area AS (
    SELECT community_area, community_area_name,
           coalesce(sum(crimes) FILTER (WHERE date > as_of.d - {{window_days}}), 0) AS cur,
           coalesce(sum(crimes) FILTER (WHERE date <= as_of.d - {{window_days}}), 0) AS prev
    FROM {AGG}, as_of
    WHERE community_area_key <> -1 AND date > as_of.d - 2 * {{window_days}}
      AND date <= as_of.d
    GROUP BY ALL
),
scored AS (
    SELECT *, (cur - prev) / sqrt(cur + prev) AS z FROM per_area
    WHERE cur + prev >= {{min_crimes}} AND cur + prev > 0
)
SELECT community_area, community_area_name AS area, cur AS current_crimes,
       prev AS previous_crimes, cur - prev AS change,
       round(100.0 * (cur - prev) / NULLIF(prev, 0), 1) AS change_pct,
       round(z, 2) AS z,
       CASE WHEN z >= 2 THEN 'rising' WHEN z <= -2 THEN 'falling'
            ELSE 'no clear change' END AS direction,
       (SELECT first_day FROM as_of) <= (SELECT d FROM as_of) - 2 * {{window_days}} + 1
           AS full_coverage
FROM scored
ORDER BY z DESC, community_area
"""),
    md("""
## 5. Monthly trend per area

A least-squares line through each area's **complete** months (months with no crimes
count as zero). `slope_per_month` is the fitted change in crimes per month, and
`slope_pct` is that slope as a percentage of the area's monthly mean. `r2` says how
well a straight line fits: a large slope with a low `r2` is a noisy area, not a trend.
At least `min_months` complete months and `min_crimes` crimes are needed.
"""),
    sql("monthly_trend", f"""
WITH {_AS_OF},
months AS (
    SELECT CAST(m AS DATE) AS month,
           row_number() OVER (ORDER BY m) - 1 AS month_index
    FROM as_of, unnest(generate_series(date_trunc('month', first_day),
                                       date_trunc('month', d), INTERVAL 1 MONTH)) AS t(m)
    WHERE CAST(m AS DATE) >= as_of.first_day AND last_day(CAST(m AS DATE)) <= as_of.d
),
areas AS (
    SELECT DISTINCT community_area, community_area_name FROM {AGG}
    WHERE community_area_key <> -1
),
counts AS (
    SELECT community_area, CAST(date_trunc('month', date) AS DATE) AS month,
           sum(crimes) AS crimes
    FROM {AGG}
    WHERE community_area_key <> -1 AND date_key <> -1
    GROUP BY ALL
),
filled AS (
    SELECT areas.community_area, areas.community_area_name, months.month,
           months.month_index, coalesce(counts.crimes, 0) AS crimes
    FROM areas CROSS JOIN months
    LEFT JOIN counts ON counts.community_area = areas.community_area
                    AND counts.month = months.month
)
SELECT community_area, community_area_name AS area, count(*) AS months,
       sum(crimes) AS crimes, round(avg(crimes), 1) AS mean_per_month,
       round(regr_slope(crimes, month_index), 2) AS slope_per_month,
       round(100.0 * regr_slope(crimes, month_index) / NULLIF(avg(crimes), 0), 1)
           AS slope_pct,
       round(regr_r2(crimes, month_index), 2) AS r2
FROM filled
GROUP BY ALL
HAVING count(*) >= {{min_months}} AND sum(crimes) >= {{min_crimes}}
ORDER BY slope_per_month DESC, community_area
"""),
    md("""
## Reading the results

- Rankings by count mostly follow population and land area; use sections 4 and 5 to
  see change.
- A `rising` area in section 4 with a flat line in section 5 is a recent change; the
  reverse is a long trend that has since levelled off.
- Recent days are revised upwards as reports are filed late, so a fall in the newest
  window can shrink after the next ingestion.
"""),
)

NOTEBOOK = Notebook(
    name=NAME,
    title="Crime trends by community area",
    cells=CELLS,
    params=PARAMS,
    requires=(AGG,),
)
