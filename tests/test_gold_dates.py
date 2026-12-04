from datetime import date, datetime, time

import duckdb
import pytest

from lakehouse import cli
from lakehouse.gold.dates import (
    PERIODS,
    UNKNOWN_KEY,
    build_dim_date,
    build_dim_time,
    date_key_sql,
    default_end,
    time_key_sql,
)
from lakehouse.gold.holidays import federal_holidays, nth_weekday, observed


@pytest.fixture
def con():
    c = duckdb.connect()
    yield c
    c.close()


# --------------------------------------------------------------------- holidays

def test_nth_weekday():
    assert nth_weekday(2026, 11, 3, 4) == date(2026, 11, 26)  # 4th Thursday
    assert nth_weekday(2026, 5, 0, -1) == date(2026, 5, 25)  # last Monday
    assert nth_weekday(2026, 12, 0, -1) == date(2026, 12, 28)
    assert nth_weekday(2026, 9, 0, 1) == date(2026, 9, 7)


def test_federal_holidays_2026():
    assert federal_holidays(2026) == {
        date(2026, 1, 1): "New Year's Day",
        date(2026, 1, 19): "Martin Luther King Jr. Day",
        date(2026, 2, 16): "Washington's Birthday",
        date(2026, 5, 25): "Memorial Day",
        date(2026, 6, 19): "Juneteenth National Independence Day",
        date(2026, 7, 4): "Independence Day",
        date(2026, 9, 7): "Labor Day",
        date(2026, 10, 12): "Columbus Day",
        date(2026, 11, 11): "Veterans Day",
        date(2026, 11, 26): "Thanksgiving Day",
        date(2026, 12, 25): "Christmas Day",
    }


def test_holidays_introduced_over_time():
    assert len(federal_holidays(1985)) == 9  # before MLK Day
    assert "Martin Luther King Jr. Day" in federal_holidays(1986).values()
    assert date(2020, 6, 19) not in federal_holidays(2020)
    assert date(2021, 6, 19) in federal_holidays(2021)


def test_observed_rule():
    assert observed(date(2026, 7, 4)) == date(2026, 7, 3)  # Saturday -> Friday
    assert observed(date(2027, 12, 25)) == date(2027, 12, 24)
    assert observed(date(2028, 12, 25)) == date(2028, 12, 25)  # Monday stays
    assert observed(date(2022, 12, 25)) == date(2022, 12, 26)  # Sunday -> Monday


# --------------------------------------------------------------------- dim_date

def test_dim_date_shape_and_keys(con):
    r = build_dim_date(con, date(2024, 1, 1), date(2026, 12, 31))
    assert r.rows == 366 + 365 + 365 + 1  # 2024 is a leap year, + unknown member
    keys = [k for (k,) in con.execute("SELECT date_key FROM gold.dim_date").fetchall()]
    assert len(keys) == len(set(keys)) and keys[0] == UNKNOWN_KEY
    gaps = con.execute(
        "SELECT count(*) FROM (SELECT date - lag(date) OVER (ORDER BY date) AS g "
        "FROM gold.dim_date WHERE date_key > 0) WHERE g <> 1").fetchone()[0]
    assert gaps == 0


def test_dim_date_attributes(con):
    build_dim_date(con, date(2026, 1, 1), date(2026, 12, 31))
    cur = con.execute("SELECT * FROM gold.dim_date WHERE date_key = 20261126")
    row = dict(zip([d[0] for d in cur.description], cur.fetchone(), strict=True))
    assert row["date"] == date(2026, 11, 26)
    assert (row["year"], row["quarter"], row["month"], row["day_of_month"]) == (2026, 4, 11, 26)
    assert (row["month_name"], row["month_short"], row["day_name"]) == ("November", "Nov",
                                                                          "Thursday")
    assert row["day_of_week"] == 4 and row["day_of_year"] == 330
    assert row["week_start"] == date(2026, 11, 23) and row["month_end"] == date(2026, 11, 30)
    assert row["quarter_start"] == date(2026, 10, 1) and row["year_month"] == "2026-11"
    assert row["holiday_name"] == "Thanksgiving Day" and row["is_holiday"]
    assert row["is_holiday_observed"] and not row["is_working_day"] and not row["is_weekend"]


def test_iso_week_at_year_boundary(con):
    build_dim_date(con, date(2026, 12, 28), date(2027, 1, 4))
    rows = dict(con.execute("SELECT date, (iso_year, iso_week) FROM gold.dim_date "
                            "WHERE date_key > 0").fetchall())
    assert rows[date(2027, 1, 1)] == (2026, 53)  # Friday Jan 1 2027 is ISO 2026-W53
    assert rows[date(2027, 1, 4)] == (2027, 1)


def test_observed_holidays_and_working_days(con):
    build_dim_date(con, date(2026, 7, 1), date(2026, 7, 6))
    rows = {d: (w, o, n) for d, w, o, n in con.execute(
        "SELECT date, is_working_day, is_holiday_observed, holiday_name FROM gold.dim_date "
        "WHERE date_key > 0").fetchall()}
    assert rows[date(2026, 7, 3)] == (False, True, None)  # Friday off for July 4
    assert rows[date(2026, 7, 4)] == (False, False, "Independence Day")
    assert rows[date(2026, 7, 6)][0] is True


def test_observed_new_year_at_range_end(con):
    build_dim_date(con, date(2021, 12, 30), date(2021, 12, 31))  # Jan 1 2022 is a Saturday
    assert con.execute("SELECT is_holiday_observed FROM gold.dim_date "
                       "WHERE date_key = 20211231").fetchone() == (True,)


def test_unknown_member_and_validation(con):
    build_dim_date(con, date(2026, 1, 1), date(2026, 1, 1))
    assert con.execute("SELECT date, month_name, day_name, is_holiday FROM gold.dim_date "
                       "WHERE date_key = -1").fetchone() == (None, "Unknown", "Unknown", False)
    with pytest.raises(ValueError, match="before start"):
        build_dim_date(con, date(2026, 2, 1), date(2026, 1, 1))


def test_default_end():
    assert default_end(date(2026, 12, 4)) == date(2027, 12, 31)


# --------------------------------------------------------------------- dim_time

def test_dim_time(con):
    r = build_dim_time(con)
    assert r.rows == 24 * 60 + 1
    rows = {k: rest for k, *rest in con.execute(
        "SELECT time_key, time, hour_12, am_pm, quarter_hour, period_of_day, "
        "is_business_hours, is_overnight FROM gold.dim_time").fetchall()}
    assert rows[0] == [time(0, 0), 12, "AM", "00:00", "night", False, True]
    assert rows[1259] == [time(12, 59), 12, "PM", "12:45", "afternoon", True, False]
    assert rows[1659][4:6] == ["afternoon", True]
    assert rows[1700][4:6] == ["evening", False]
    assert rows[2359][3:] == ["23:45", "late evening", False, True]
    assert rows[-1][4] == "unknown"


def test_periods_cover_every_hour_once():
    hours = [h for _, lo, hi in PERIODS for h in range(lo, hi + 1)]
    assert sorted(hours) == list(range(24))


# --------------------------------------------------------------------- key helpers

def test_key_helpers_join_facts(con):
    build_dim_date(con, date(2026, 1, 1), date(2026, 12, 31))
    build_dim_time(con)
    con.execute("CREATE TABLE f (ts TIMESTAMP)")
    con.executemany("INSERT INTO f VALUES (?)", [(datetime(2026, 11, 26, 17, 5, 59),), (None,)])
    rows = con.execute(
        f"SELECT d.day_name, t.period_of_day FROM f "
        f"JOIN gold.dim_date d ON d.date_key = {date_key_sql('f.ts')} "
        f"JOIN gold.dim_time t ON t.time_key = {time_key_sql('f.ts')} ORDER BY 1").fetchall()
    assert rows == [("Thursday", "evening"), ("Unknown", "unknown")]  # NULL -> unknown member


# ------------------------------------------------------------------------------ CLI

def test_cli_gold_dates(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["gold", "dates", "--db", db, "--start", "2025-01-01",
                     "--end", "2025-12-31"]) == 0
    out = capsys.readouterr().out
    assert "gold.dim_date: 366 rows (2025-01-01 .. 2025-12-31" in out
    assert "gold.dim_time: 1441 rows" in out
    assert cli.main(["gold", "dates", "--db", db, "--start", "nope"]) == 1
    assert cli.main(["gold", "dates", "--db", db, "--start", "2025-02-01",
                     "--end", "2025-01-01"]) == 1
