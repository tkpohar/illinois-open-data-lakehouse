"""docs/kpis.md (Milestone 56) must stay true: its structure, the tables and columns it
names, its reference queries, and their agreement with the notebooks and gold aggregates.
Hand-built rows with known answers pin down the rules that are easy to get wrong."""

import re
import shutil
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from lakehouse import cli
from lakehouse.analysis import NOTEBOOKS
from lakehouse.analysis import notebook as nbk
from lakehouse.orchestration.dag import DagRun, StepRun
from lakehouse.orchestration.history import record_run, run_stats
from lakehouse.quality import results as qr

ROOT = Path(__file__).resolve().parents[1]
TEXT = (ROOT / "docs" / "kpis.md").read_text()
FIELDS = ("Question", "Definition", "Formula", "Unit", "Source", "Grain", "Dimensions",
          "Good direction", "Caveats", "Reconciles with")
DIRECTIONS = {"up", "down", "context"}


def _parse() -> dict[str, dict]:
    parts = re.split(r"^### `(\w+)` — (.+)$", TEXT, flags=re.M)
    kpis = {}
    for i in range(1, len(parts), 3):
        kpi_id, title, body = parts[i], parts[i + 1].strip(), parts[i + 2]
        body = body.split("\n## ", 1)[0]
        fields = dict(re.findall(r"^\| ([A-Z][\w ]+?) \| (.+) \|$", body, re.M))
        fields.pop("Field", None)
        queries = re.findall(r"```sql\n(.*?)```", body, re.S)
        kpis[kpi_id] = {"title": title, "fields": fields, "queries": queries}
    return kpis


KPIS = _parse()
IDS = list(KPIS)


def sql_of(kpi_id: str) -> str:
    return KPIS[kpi_id]["queries"][0]


def value(con, kpi_id: str):
    return con.execute(sql_of(kpi_id)).fetchone()[0]


def rounded(con, kpi_id: str, digits: int = 1):
    """The KPI rounded as SQL rounds (half away from zero), like the notebooks."""
    return con.execute(f"SELECT round(value, {digits}) FROM ({sql_of(kpi_id)})").fetchone()[0]


def cell(con, notebook: str, name: str, params=None) -> list[dict]:
    return nbk.execute(NOTEBOOKS[notebook], con, params)[name].as_dicts()


@pytest.fixture(scope="module")
def fixture_db(tmp_path_factory):
    db = tmp_path_factory.mktemp("kpi") / "lakehouse.duckdb"
    assert cli.main(["run", "--fixtures", "--db", str(db), "--no-alerts"]) == 0
    assert cli.main(["dq", "--gold", "--db", str(db), "--record"]) == 0
    return db


@pytest.fixture(scope="module")
def con(fixture_db):
    c = duckdb.connect(str(fixture_db), read_only=True)
    yield c
    c.close()


@pytest.fixture
def scratch(fixture_db, tmp_path):
    """A writable copy of the fixture lakehouse, for hand-built rows."""
    db = tmp_path / "copy.duckdb"
    shutil.copy(fixture_db, db)
    c = duckdb.connect(str(db))
    yield c
    c.close()


def insert(con, table: str, rows: list[dict]) -> None:
    con.execute(f"DELETE FROM {table}")
    for row in rows:
        cols = ", ".join(row)
        marks = ", ".join("?" for _ in row)
        con.execute(f"INSERT INTO {table} ({cols}) VALUES ({marks})", list(row.values()))


def columns(con, table: str) -> set[str]:
    schema, name = table.split(".")
    return {r[0] for r in con.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ?", [schema, name]).fetchall()}


# --- structure --------------------------------------------------------------------------


def test_there_are_kpis_for_every_domain():
    assert len(KPIS) >= 15
    assert len(set(IDS)) == len(IDS)
    for prefix in ("crime", "sr_", "taxi_", "pipeline_", "dq_"):
        assert any(prefix in k for k in IDS), prefix


@pytest.mark.parametrize("kpi_id", IDS)
def test_every_entry_is_complete(kpi_id):
    kpi = KPIS[kpi_id]
    assert re.fullmatch(r"[a-z][a-z0-9_]*", kpi_id)
    assert set(kpi["fields"]) == set(FIELDS), set(FIELDS) ^ set(kpi["fields"])
    assert all(v.strip() for v in kpi["fields"].values())
    assert kpi["fields"]["Good direction"] in DIRECTIONS
    assert len(kpi["queries"]) == 1, "exactly one reference query"
    if kpi_id.endswith("_pct"):
        assert kpi["fields"]["Unit"] == "%"


def test_index_lists_every_kpi_once_in_order_with_matching_fields():
    index = TEXT.split("## Index", 1)[1].split("\n## ", 1)[0]
    rows = re.findall(r"^\| `(\w+)` \| (.+?) \| (.+?) \| (\w+) \| (.+?) \|$", index, re.M)
    assert [r[0] for r in rows] == IDS
    for kpi_id, title, unit, direction, _ in rows:
        f = KPIS[kpi_id]["fields"]
        assert (title, unit, direction) == (KPIS[kpi_id]["title"], f["Unit"],
                                            f["Good direction"]), kpi_id


# --- the schema -------------------------------------------------------------------------


@pytest.mark.parametrize("kpi_id", IDS)
def test_source_and_dimensions_exist(con, kpi_id):
    f = KPIS[kpi_id]["fields"]
    (source,) = re.findall(r"`(\w+\.\w+)`", f["Source"])
    cols = columns(con, source)
    assert cols, f"{source} does not exist"
    for dim in re.findall(r"`(\w+)`", f["Dimensions"]):
        assert dim in cols, f"{kpi_id}: {source} has no column {dim}"
    for key in re.findall(r"`(\w+)`", f["Grain"]):
        assert key in cols, f"{kpi_id}: {source} has no column {key}"
    assert source in sql_of(kpi_id), "the query reads the source it names"


def test_every_table_and_column_named_exists(con):
    for schema, table, column in re.findall(r"`(gold|ops|quality)\.(\w+)(?:\.(\w+))?`", TEXT):
        cols = columns(con, f"{schema}.{table}")
        assert cols, f"{schema}.{table} does not exist"
        if column:
            assert column in cols, f"{schema}.{table}.{column}"


def test_every_notebook_reference_exists(con):
    refs = re.findall(r"`([\w-]+)\.(\w+)\.(\w+)`", TEXT)
    notebook_refs = [r for r in refs if r[0] in NOTEBOOKS]
    assert len(notebook_refs) >= 10
    for notebook, name, column in notebook_refs:
        rows = nbk.execute(NOTEBOOKS[notebook], con)[name]
        assert column in rows.columns, f"{notebook}.{name} has no column {column}"


def test_sla_hours_in_the_doc_is_the_code_constant():
    from lakehouse.gold.facts import SLA_HOURS

    assert f"**{SLA_HOURS} hours**" in TEXT
    assert f"INTERVAL {SLA_HOURS} HOUR" in sql_of("sr_on_time_pct")


# --- the queries ------------------------------------------------------------------------


@pytest.mark.parametrize("kpi_id", IDS)
def test_every_query_returns_one_value(con, kpi_id):
    cur = con.execute(sql_of(kpi_id))
    rows = cur.fetchall()
    assert [d[0] for d in cur.description] == ["value"]
    assert len(rows) == 1
    assert rows[0][0] is None or isinstance(rows[0][0], (int, float))


def test_queries_give_no_value_on_empty_tables(scratch):
    for table in ("gold.fact_crime_incidents", "gold.agg_daily_crime_by_community_area",
                  "gold.fact_service_requests", "gold.fact_taxi_trips", "ops.pipeline_runs",
                  "quality.results"):
        scratch.execute(f"DELETE FROM {table}")
    for kpi_id in IDS:
        v = value(scratch, kpi_id)
        assert v in (None, 0), (kpi_id, v)  # counts are 0, everything else has no value
        if v == 0:
            assert KPIS[kpi_id]["fields"]["Unit"] == "count", kpi_id


# --- reconciliation on the fixture lakehouse --------------------------------------------


def test_crime_kpis_reconcile(con):
    cov = cell(con, "crime-trends", "coverage")[0]
    agg = con.execute("SELECT sum(crimes), sum(arrests), sum(domestic_crimes) "
                      "FROM gold.agg_daily_crime_by_community_area").fetchone()
    assert value(con, "crimes") == cov["crimes"] == agg[0]
    assert value(con, "arrest_rate_pct") == pytest.approx(100 * agg[1] / agg[0])
    assert value(con, "domestic_share_pct") == pytest.approx(100 * agg[2] / agg[0])
    days = (cov["last_day"] - cov["first_day"]).days + 1
    assert value(con, "crimes_per_day") == pytest.approx(
        (cov["crimes"] - cov["crimes_without_date"]) / days)


def test_violent_share_matches_the_monthly_notebook_column(con):
    for month in cell(con, "crime-trends", "monthly"):
        start = month["month"] + "-01"
        restricted = sql_of("violent_crime_share_pct").replace(
            "FROM gold.agg_daily_crime_by_community_area",
            "FROM gold.agg_daily_crime_by_community_area "
            f"WHERE date_trunc('month', date) = DATE '{start}'")
        got = con.execute(f"SELECT round(value, 1) FROM ({restricted})").fetchone()[0]
        assert got == month["violent_pct"], month


def test_311_kpis_reconcile(con):
    cov = cell(con, "311-response", "coverage", {"min_requests": 0})[0]
    assert value(con, "service_requests") == cov["requests"] - cov["duplicates"]
    assert value(con, "sr_duplicate_rate_pct") == pytest.approx(
        100 * cov["duplicates"] / cov["requests"])
    assert value(con, "sr_open_requests") == cov["open"]
    agg = con.execute("SELECT sum(resolved_within_sla), sum(resolved_requests) "
                      "FROM gold.agg_311_sla_by_department").fetchone()
    expected = 100 * agg[0] / agg[1] if agg[1] else None
    assert value(con, "sr_resolved_on_time_pct") == pytest.approx(expected)


def test_taxi_kpis_reconcile(con):
    cov = cell(con, "taxi-demand", "coverage")[0]
    assert cov["trips_without_start"] == 0  # so "trips" and "trips with a start" agree
    assert value(con, "taxi_trips") == cov["trips"]
    assert value(con, "taxi_trips_per_day") == pytest.approx(cov["trips"] / cov["days"])
    assert value(con, "taxi_outlier_rate_pct") == pytest.approx(
        100 * cov["outlier_trips"] / cov["trips"])


def test_dq_pass_rate_reconciles(scratch):
    con = scratch  # qr.latest() makes sure its tables exist, so it needs write access
    latest = qr.latest(con)
    judged = [r for r in latest if r["status"] != "skipped"]
    assert judged
    expected = 100 * sum(r["status"] == "pass" for r in judged) / len(judged)
    assert value(con, "dq_pass_rate_pct") == pytest.approx(expected)


# --- hand-built rows with known answers -------------------------------------------------


T0 = datetime(2026, 1, 10, 12, 0)


def _sr(n, *, created, status, hours=None, duplicate=False, dept="ROADS"):
    closed = created + timedelta(hours=hours) if hours is not None else None
    return {"sr_number": f"SR{n}", "created_at": created, "closed_at": closed,
            "last_modified_at": closed or created, "status": status,
            "is_open": status == "OPEN", "is_duplicate": duplicate,
            "owner_department": dept, "sr_type": "Pothole", "resolution_hours": hours,
            "request_count": 1, "open_count": int(status == "OPEN"),
            "completed_count": int(status == "COMPLETED"),
            "canceled_count": int(status == "CANCELED"), "duplicate_count": int(duplicate),
            "resolved_count": int(hours is not None),
            "resolved_within_sla_count": int(hours is not None and hours <= 72),
            "created_date_key": int(created.strftime("%Y%m%d")), "location_key": -1}


def test_on_time_rate_counts_overdue_open_requests_as_missed(scratch):
    now = T0 + timedelta(days=30)  # analysis time = the newest timestamp
    insert(scratch, "gold.fact_service_requests", [
        _sr(1, created=T0, status="COMPLETED", hours=10),            # on time
        _sr(2, created=T0, status="COMPLETED", hours=100),           # late
        _sr(3, created=T0, status="OPEN"),                           # overdue: a miss
        _sr(4, created=now - timedelta(hours=10), status="OPEN"),    # too young: left out
        _sr(5, created=T0, status="CANCELED", hours=5),              # canceled: left out
        _sr(6, created=T0, status="COMPLETED", hours=1, duplicate=True),  # left out
        _sr(7, created=now - timedelta(hours=80), status="COMPLETED", hours=80),  # late
        _sr(8, created=now, status="COMPLETED", hours=0),            # sets the as-of time
    ])
    # eligible: 1, 2, 3, 7 (8 is too young); on time: 1
    assert value(scratch, "sr_on_time_pct") == pytest.approx(25.0)
    # resolved only, duplicates and canceled included: 1, 2, 5, 6, 7, 8 -> 1, 5, 6, 8 on time
    assert value(scratch, "sr_resolved_on_time_pct") == pytest.approx(100 * 4 / 6)
    assert value(scratch, "sr_open_requests") == 2
    assert value(scratch, "service_requests") == 7
    assert value(scratch, "sr_duplicate_rate_pct") == pytest.approx(12.5)
    # completed non-duplicates: 10, 100, 80, 0 -> median 45
    assert value(scratch, "sr_median_resolution_hours") == pytest.approx(45.0)
    # one department, so the notebook's per-department columns are the KPIs
    (dept,) = cell(scratch, "311-response", "departments", {"min_requests": 0})
    assert dept["sla_pct"] == rounded(scratch, "sr_on_time_pct")
    assert dept["median_hours"] == rounded(scratch, "sr_median_resolution_hours")


def _trip(n, *, day, hour=10, fare=10.0, tips=0.0, pay="CREDIT CARD", outlier=False):
    start = datetime(2026, 1, day, hour, 0)
    return {"trip_id": f"T{n}", "trip_start_at": start,
            "pickup_date_key": int(start.strftime("%Y%m%d")), "pickup_time_key": hour * 100,
            "pickup_location_key": -1, "taxi_id": "taxi", "company": "Co",
            "payment_type": pay, "fare": fare, "tips": tips, "trip_count": 1,
            "is_outlier": outlier, "outlier_count": int(outlier),
            "clean_trip_count": int(not outlier), "trip_miles": 2.0,
            "duration_minutes": 10.0}


def test_taxi_kpis_on_known_trips(scratch):
    insert(scratch, "gold.fact_taxi_trips", [
        _trip(1, day=1, fare=10, tips=2),
        _trip(2, day=1, fare=30, tips=3),
        _trip(3, day=4, fare=20, tips=0, pay="CASH"),     # cash: no tip data
        _trip(4, day=4, fare=500, tips=400, outlier=True),  # outlier: not a fare
    ])
    assert value(scratch, "taxi_trips") == 4
    assert value(scratch, "taxi_trips_per_day") == pytest.approx(1.0)  # 4 trips, 4 days
    assert value(scratch, "taxi_outlier_rate_pct") == pytest.approx(25.0)
    assert value(scratch, "taxi_median_fare") == pytest.approx(20.0)
    assert value(scratch, "taxi_tip_rate_pct") == pytest.approx(100 * 5 / 40)
    # every trip starts at 10:00, one period of the day: the notebook row is the KPI
    (period,) = cell(scratch, "taxi-demand", "by_period")
    assert period["median_fare"] == rounded(scratch, "taxi_median_fare", 2)
    assert period["tip_pct"] == rounded(scratch, "taxi_tip_rate_pct")


def test_crimes_per_day_counts_days_without_crimes(scratch):
    def crime(n, day):
        at = datetime(2026, 2, day, 9, 0)
        return {"crime_id": n, "occurred_at": at, "date_key": int(at.strftime("%Y%m%d")),
                "incident_count": 1, "arrest_count": int(n == 1),
                "domestic_count": 0, "location_key": -1, "crime_type_key": -1}

    insert(scratch, "gold.fact_crime_incidents",
           [crime(1, 1), crime(2, 1), crime(3, 10)])
    assert value(scratch, "crimes") == 3
    assert value(scratch, "crimes_per_day") == pytest.approx(3 / 10)
    assert value(scratch, "arrest_rate_pct") == pytest.approx(100 / 3)


def test_pipeline_success_rate_uses_the_last_30_runs(scratch):
    scratch.execute("DELETE FROM ops.pipeline_step_runs")
    scratch.execute("DELETE FROM ops.pipeline_runs")
    for i in range(40):  # the 10 oldest all failed; of the last 30, every 5th failed
        t = datetime(2026, 1, 1) + timedelta(days=i)
        failed = i < 10 or i % 5 == 0
        step = StepRun("load", "failed" if failed else "success", attempts=1,
                       duration_s=1.0, started_at=t, finished_at=t + timedelta(seconds=1),
                       error="boom" if failed else None)
        record_run(scratch, DagRun(f"r{i:02d}", [step], 1.0, pipeline="lakehouse",
                                   started_at=t, finished_at=t + timedelta(seconds=1)))
    assert value(scratch, "pipeline_success_rate_pct") == pytest.approx(100 * 24 / 30)
    assert rounded(scratch, "pipeline_success_rate_pct") == run_stats(
        scratch, last=30)["success_rate_pct"]


def test_dq_pass_rate_counts_each_check_once_by_its_latest_result(scratch):
    scratch.execute("DELETE FROM quality.results")

    def row(name, status, check_type="expectation"):
        return qr.ResultRow(check_type, "silver.crimes", name, status, 1.0, {})

    qr.record(scratch, [row("a", "fail"), row("b", "pass"), row("c", "pass")])
    qr.record(scratch, [row("a", "pass"), row("b", "warn"), row("d", "skipped"),
                        row("2026-01-01", "pass", "anomaly")])
    qr.record(scratch, [row("2026-01-02", "fail", "anomaly")])  # the same anomaly series
    # latest: a pass, b warn, c pass, d skipped, anomaly series fail -> 2 of 4 judged
    assert value(scratch, "dq_pass_rate_pct") == pytest.approx(50.0)
