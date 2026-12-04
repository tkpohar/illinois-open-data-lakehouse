# Gold: date and time dimensions

The gold layer is a **star schema**: fact tables (crimes, 311 requests, taxi trips) joined
to shared dimensions. The first two dimensions describe *when*.

```bash
lakehouse gold dates                                    # 2001-01-01 .. end of next year
lakehouse gold dates --start 2013-01-01 --end 2023-12-31
```

```
gold.dim_date: 9862 rows (2001-01-01 .. 2027-12-31, plus unknown member)
gold.dim_time: 1441 rows (one per minute, plus unknown member)
```

## Keys

Both dimensions use **smart integer keys** that a fact can compute directly from its
timestamp, so no lookup is needed:

| Dimension | Key | Example |
|---|---|---|
| `gold.dim_date` | `date_key = YYYYMMDD` | `20261126` |
| `gold.dim_time` | `time_key = HHMM` (minute grain) | `1705` for 17:05 |

Each dimension also has an **unknown member** with key `-1`, so facts with a missing
timestamp still join and are counted under "Unknown" instead of disappearing. Fact
builds derive keys with the shared helpers, which apply that rule:

```python
from lakehouse.gold.dates import date_key_sql, time_key_sql

date_key_sql("occurred_at")   # coalesce(CAST(strftime(occurred_at, '%Y%m%d') AS INTEGER), -1)
time_key_sql("occurred_at")   # coalesce(CAST(hour(occurred_at) * 100 + minute(occurred_at) AS INTEGER), -1)
```

Timestamps in silver are Chicago local time ([silver crimes](silver-crimes.md#cleaning-rules)),
so `time_key` is the local time of day. That's what hour-of-day analysis needs.

## `gold.dim_date`

One row per calendar day. The default range starts on 2001-01-01, where the crimes
dataset begins, and ends on December 31 of next year.

| Column | Example (2026-11-26) | Notes |
|---|---|---|
| `date_key`, `date` | 20261126, 2026-11-26 | |
| `year`, `quarter`, `month`, `day_of_month` | 2026, 4, 11, 26 | |
| `month_name`, `month_short`, `year_month` | November, Nov, 2026-11 | |
| `day_of_week`, `day_name` | 4, Thursday | ISO: Monday = 1 … Sunday = 7 |
| `day_of_year` | 330 | |
| `iso_week`, `iso_year` | 48, 2026 | ISO weeks: 2027-01-01 belongs to 2026-W53 |
| `week_start`, `month_start`, `month_end`, `quarter_start` | 2026-11-23, … | weeks start on Monday |
| `is_weekend` | false | Saturday or Sunday |
| `holiday_name`, `is_holiday` | Thanksgiving Day, true | on the holiday's **actual** date |
| `is_holiday_observed` | true | the federal day off: a Saturday holiday is observed on Friday, a Sunday holiday on Monday |
| `is_working_day` | false | Monday–Friday and not an observed holiday |

### US federal holidays

Computed by rule (`lakehouse.gold.holidays`, following 5 U.S.C. 6103), so no calendar
file is needed:

| Holiday | Rule |
|---|---|
| New Year's Day | January 1 |
| Martin Luther King Jr. Day | 3rd Monday of January (from 1986) |
| Washington's Birthday | 3rd Monday of February |
| Memorial Day | last Monday of May |
| Juneteenth National Independence Day | June 19 (from 2021) |
| Independence Day | July 4 |
| Labor Day | 1st Monday of September |
| Columbus Day | 2nd Monday of October |
| Veterans Day | November 11 |
| Thanksgiving Day | 4th Thursday of November |
| Christmas Day | December 25 |

These are *federal* holidays. City of Chicago and Illinois state holidays (e.g.
Lincoln's Birthday, Casimir Pulaski Day) are not included.

## `gold.dim_time`

One row per minute of the day (1,440) plus the unknown member.

| Column | Example (17:05) | Notes |
|---|---|---|
| `time_key`, `time`, `hh_mm` | 1705, 17:05:00, 17:05 | |
| `hour`, `minute`, `hour_12`, `am_pm` | 17, 5, 5, PM | |
| `quarter_hour` | 17:00 | start of the 15-minute bucket (taxi times are rounded to 15 min) |
| `period_of_day` | evening | night 0–5, morning 6–11, afternoon 12–16, evening 17–20, late evening 21–23 |
| `is_business_hours` | false | 09:00–16:59 |
| `is_overnight` | false | 22:00–05:59 |

## Building

Both tables are rebuilt in full (they're small), and `dim_date` is built in one
transaction. The fact tables (Milestones 34–36) will join to them on `date_key` /
`time_key`.
