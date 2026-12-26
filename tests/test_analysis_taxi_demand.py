"""The taxi-demand notebook against a pure-Python reference on a synthetic month
(July 2025: Tuesday to Thursday occur five times, July 4 is a holiday)."""

import json
from collections import Counter
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import duckdb
import pytest

from lakehouse import cli
from lakehouse.analysis import NOTEBOOKS, taxi_demand
from lakehouse.analysis import notebook as nbk
from lakehouse.gold.dates import build_dim_date, build_dim_time

ROOT = Path(__file__).resolve().parents[1]
NB = taxi_demand.NOTEBOOK
COMMITTED = ROOT / "notebooks" / "taxi_demand_by_hour_and_day.ipynb"
FIRST, LAST = date(2025, 7, 1), date(2025, 7, 31)
EMPTY_DAY = date(2025, 7, 15)  # a Tuesday with no trips at all
HOLIDAY = date(2025, 7, 4)
LOCATION = {8: 1, 17: 2, 22: 1, 13: 3}  # hour -> pickup_location_key


def half_up(x, digits=1):
    """Round half away from zero, like SQL's round (Python's round is to even)."""
    q = Decimal(1).scaleb(-digits)
    return float(Decimal(repr(x)).quantize(q, rounding=ROUND_HALF_UP))


def _working(day):
    return day.isoweekday() <= 5 and day != HOLIDAY


def _trips():
    rows, n, day = [], 0, FIRST
    while day <= LAST:
        if day != EMPTY_DAY:
            plan = ({8: 10, 17: 8, 13: 1} if _working(day) else {22: 6, 13: 2})
            for hour, count in plan.items():
                for k in range(count):
                    start = datetime(day.year, day.month, day.day, hour, 15 * (k % 4))
                    card = n % 2 == 0
                    fare = 10.0 + hour
                    rows.append((f"t{n}", f"taxi{n % 7}", f"co{n % 3}",
                                 "CREDIT CARD" if card else "CASH", start,
                                 hour * 100 + start.minute, LOCATION[hour], n % 10 == 0,
                                 2.0 if hour != 17 else 4.0,
                                 12.0 if hour != 17 else 24.0, fare,
                                 0.2 * fare if card else 0.0))
                    n += 1
        day += timedelta(days=1)
    for k in range(2):  # no start time
        rows.append((f"nostart{k}", "taxiX", "co0", "CASH", None, -1, 3, False, 1.0,
                     5.0, 5.0, 0.0))
    return rows


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect(":memory:")
    build_dim_date(c, date(2025, 1, 1), date(2025, 12, 31))
    build_dim_time(c)
    c.execute("CREATE TABLE gold.dim_location AS SELECT * FROM (VALUES "
              "(1, 8, 'Near North Side'), (2, 76, 'O''Hare'), (3, NULL, NULL)) "
              "t(location_key, community_area, community_area_name)")
    c.execute("""CREATE TABLE gold.fact_taxi_trips (trip_id VARCHAR, taxi_id VARCHAR,
        company VARCHAR, payment_type VARCHAR, trip_start_at TIMESTAMP,
        pickup_time_key INTEGER, pickup_location_key INTEGER, is_outlier BOOLEAN,
        trip_miles DOUBLE, duration_minutes DOUBLE, fare DOUBLE, tips DOUBLE)""")
    c.executemany("INSERT INTO gold.fact_taxi_trips VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                  _trips())
    yield c
    c.close()


@pytest.fixture(scope="module")
def run(con):
    return nbk.execute(NB, con)


def _days():
    return [FIRST + timedelta(days=i) for i in range((LAST - FIRST).days + 1)]


def _started():
    return [r for r in _trips() if r[4] is not None]


def test_coverage(run):
    (row,) = run["coverage"].as_dicts()
    assert (row["first_day"], row["last_day"], row["days"]) == (FIRST, LAST, 31)
    assert row["working_days"] == sum(map(_working, _days())) == 22
    assert row["trips"] == len(_trips()) and row["trips_without_start"] == 2
    assert row["outlier_trips"] == sum(r[7] for r in _started())
    assert (row["taxis"], row["companies"]) == (7, 3)


def test_weekdays_average_over_calendar_days(run):
    rows = {r["day_of_week"]: r for r in run["weekdays"].as_dicts()}
    occurrences = Counter(d.isoweekday() for d in _days())
    trips = Counter(r[4].isoweekday() for r in _started())
    mean = len(_started()) / 31
    assert occurrences[2] == 5 and occurrences[1] == 4
    for dow in range(1, 8):
        r = rows[dow]
        assert (r["days"], r["trips"]) == (occurrences[dow], trips[dow])
        assert r["trips_per_day"] == half_up(trips[dow] / occurrences[dow], 1)
        assert r["index"] == half_up(100 * (trips[dow] / occurrences[dow]) / mean, 0)
    assert [rows[d]["day_name"] for d in (1, 7)] == ["Monday", "Sunday"]
    # Tuesday has five occurrences and one empty day, so 4 x 19 trips over 5 days
    assert rows[2]["trips_per_day"] == half_up(4 * 19 / 5, 1)


def test_hours_split_working_and_other_days(run):
    rows = {r["hour"]: r for r in run["hours"].as_dicts()}
    assert list(rows) == list(range(24))
    working = [d for d in _days() if _working(d)]
    other = [d for d in _days() if not _working(d)]
    counts = Counter((r[4].hour, _working(r[4].date())) for r in _started())
    for hour, r in rows.items():
        assert r["working_day_trips"] == half_up(counts[(hour, True)] / len(working), 1)
        assert r["other_day_trips"] == half_up(counts[(hour, False)] / len(other), 1)
    assert rows[8]["working_share_pct"] == half_up(100 * 10 / 19, 1)
    assert rows[22]["other_share_pct"] == 75.0 and rows[22]["working_share_pct"] == 0
    assert round(sum(row["working_share_pct"] for row in rows.values())) == 100


def test_july_4_counts_as_a_non_working_day(run):
    rows = {r["hour"]: r for r in run["hours"].as_dicts()}
    other_days = 8 + 1  # four weekends and the holiday
    assert rows[22]["other_day_trips"] == half_up(6 * other_days / other_days, 1)
    grid = {r["hour"]: r for r in run["week_grid"].as_dicts()}
    fridays = [d for d in _days() if d.isoweekday() == 5]
    assert grid[22]["fri"] == half_up(6 / len(fridays), 1)  # only the holiday Friday
    assert grid[8]["fri"] == half_up(10 * (len(fridays) - 1) / len(fridays), 1)


def test_week_grid_is_complete(run):
    rows = run["week_grid"].as_dicts()
    assert [r["hour"] for r in rows] == list(range(24))
    assert run["week_grid"].columns == ["hour", "mon", "tue", "wed", "thu", "fri", "sat",
                                        "sun"]
    assert all(r[d] is not None for r in rows for d in ("mon", "sun"))
    assert rows[3]["mon"] == 0 and rows[22]["sat"] == 6


def test_peak_hours(run, con):
    rows = run["peak_hours"].as_dicts()
    assert len(rows) == 10
    assert (rows[0]["day_name"], rows[0]["hour"]) == ("Monday", 8)
    assert rows[0]["slot"] == "08:00-08:59" and rows[0]["trips_per_day"] == 10
    per_day = [r["trips_per_day"] for r in rows]
    assert per_day == sorted(per_day, reverse=True)
    assert len(nbk.execute(NB, con, {"top": 3})["peak_hours"].rows) == 3


def test_trip_characteristics_use_clean_trips(run):
    rows = {r["period_of_day"]: r for r in run["by_period"].as_dicts()}
    clean = [r for r in _started() if not r[7]]
    assert sum(r["clean_trips"] for r in rows.values()) == len(clean)
    assert rows["evening"]["median_miles"] == 4.0 and rows["evening"]["mph"] == 10.0
    assert rows["morning"]["mph"] == 10.0
    assert all(r["tip_pct"] == 20.0 for r in rows.values())  # cash tips not counted
    assert [r["period_of_day"] for r in run["by_period"].as_dicts()] == [
        "morning", "afternoon", "evening", "late evening"]


def test_pickup_areas(run, con):
    rows = {r["area"]: r for r in run["pickup_areas"].as_dicts()}
    assert set(rows) == {"Near North Side", "O'Hare"}  # unknown area left out
    known = [r for r in _started() if r[6] in (1, 2)]
    nns = [r for r in known if r[6] == 1]
    assert rows["Near North Side"]["trips"] == len(nns)
    assert rows["Near North Side"]["share_pct"] == half_up(100 * len(nns) / len(known), 1)
    assert rows["O'Hare"]["evening_pct"] == 100
    late = sum(1 for r in nns if r[4].hour == 22)
    assert rows["Near North Side"]["evening_pct"] == half_up(100 * late / len(nns), 1)
    assert rows["Near North Side"]["non_working_day_pct"] == half_up(100 * late / len(nns), 1)
    big = nbk.execute(NB, con, {"min_trips": 200})["pickup_areas"].as_dicts()
    assert [r["area"] for r in big] == ["Near North Side"]


# --- exports and CLI ------------------------------------------------------------------


def test_committed_notebook_is_up_to_date():
    assert COMMITTED.read_text() == nbk.to_ipynb(NB), (
        "regenerate: lakehouse analysis taxi-demand --ipynb "
        "notebooks/taxi_demand_by_hour_and_day.ipynb")


def test_ipynb_code_gives_the_same_rows(con, run, tmp_path):
    db = tmp_path / "taxi.duckdb"
    con.execute(f"ATTACH '{db}' AS out")
    con.execute("CREATE SCHEMA out.gold")
    for table in ("fact_taxi_trips", "dim_date", "dim_time", "dim_location"):
        con.execute(f"CREATE TABLE out.gold.{table} AS SELECT * FROM gold.{table}")
    con.execute("DETACH out")
    source = nbk.to_ipynb(NB).replace(json.dumps("data/lakehouse.duckdb")[1:-1], str(db))
    ns = nbk.run_ipynb_cells(source, {})
    try:
        for name, result in run.results.items():
            assert ns[name].fetchall() == result.rows, name
    finally:
        ns["con"].close()


def test_cli_on_the_fixture_pipeline(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["run", "--fixtures", "--db", db, "--no-alerts"]) == 0
    capsys.readouterr()
    assert cli.main(["analysis", "taxi-demand", "--db", db, "--min-trips", "0",
                     "--json"]) == 0
    res = json.loads(capsys.readouterr().out)["results"]
    assert res["coverage"][0]["trips"] == 4 and res["coverage"][0]["days"] == 2
    assert {r["area"] for r in res["pickup_areas"]} == {"Near North Side", "O'Hare"}
    assert len(res["hours"]) == 24
    assert set(NOTEBOOKS) == {"crime-trends", "311-response", "taxi-demand"}
