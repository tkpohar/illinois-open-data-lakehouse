import json
from datetime import date
from pathlib import Path

import pytest

from lakehouse import cli
from lakehouse.fixtures import load_fixtures
from lakehouse.gold.build import build_all
from lakehouse.gold.dates import build_dim_date
from lakehouse.gold.facts import SLA_HOURS, SR_DIMENSIONS, build_fact_service_requests
from lakehouse.reference import load_all
from lakehouse.silver import service_requests
from lakehouse.silver.registry import REGISTRY
from lakehouse.silver.typing import MissingInputError
from lakehouse.storage.bronze import BronzeStore

SRS = json.loads((Path(__file__).parent / "fixtures" / "chicago_311_sample.json"
                  ).read_text())
F = "gold.fact_service_requests"


@pytest.fixture
def lake():
    s = BronzeStore(":memory:")
    load_fixtures(s)
    load_all(s)
    REGISTRY.run(s)
    yield s
    s.close()


def rows(store, sql):
    cur = store.con.execute(sql)
    cols = [x[0] for x in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def test_build_all_includes_311_fact(lake):
    built = build_all(lake.con)
    assert built.skipped == {}
    res = built.results["fact_service_requests"]
    assert res.table == F and res.rows == 4
    assert not any(res.remapped.values())
    # only the two open requests sit on closed_date_key's "not closed" member
    assert res.unknown == {"created_date_key": 0, "created_time_key": 0,
                           "closed_date_key": 2, "location_key": 0}


def test_keys_and_measures_per_request(lake):
    build_all(lake.con)
    by_sr = {r["sr_number"]: r for r in rows(lake, f"SELECT * FROM {F}")}
    first = by_sr["SR26-00000001"]
    assert (first["created_date_key"], first["created_time_key"],
            first["closed_date_key"]) == (20260102, 815, 20260104)
    assert first["location_key"] == 28 * 10000 + 12 * 100 + 27
    assert first["resolution_hours"] == 54.5
    assert (first["completed_count"], first["resolved_count"],
            first["resolved_within_sla_count"], first["open_count"]) == (1, 1, 1, 0)
    still_open = by_sr["SR26-00000002"]
    assert still_open["closed_date_key"] == -1 and still_open["resolution_hours"] is None
    assert (still_open["open_count"], still_open["resolved_count"],
            still_open["resolved_within_sla_count"]) == (1, 0, 0)
    assert by_sr["SR26-00000003"]["duplicate_count"] == 1
    assert by_sr["SR26-00000004"]["canceled_count"] == 1


def test_star_join_and_resolution_rollup(lake):
    build_all(lake.con)
    star = rows(lake, f"""
        SELECT c.date AS created, d.day_name, t.period_of_day, l.community_area_name,
               x.date AS closed, f.sr_number
        FROM {F} f
        JOIN gold.dim_date c ON c.date_key = f.created_date_key
        JOIN gold.dim_date x ON x.date_key = f.closed_date_key
        JOIN gold.dim_date d ON d.date_key = f.created_date_key
        JOIN gold.dim_time t ON t.time_key = f.created_time_key
        JOIN gold.dim_location l USING (location_key)
        ORDER BY f.sr_number""")
    assert len(star) == 4  # inner joins keep open requests too
    assert star[0]["created"] == date(2026, 1, 2) and star[0]["closed"] == date(2026, 1, 4)
    assert star[1]["closed"] is None  # unknown member: not closed yet
    totals = lake.con.execute(f"""
        SELECT sum(request_count), sum(open_count), sum(completed_count),
               sum(canceled_count), sum(duplicate_count), sum(resolved_count),
               sum(resolved_within_sla_count),
               round(sum(resolution_hours) / sum(resolved_count), 3)
        FROM {F}""").fetchone()
    assert totals == (4, 2, 1, 1, 1, 2, 2, round((54.5 + 1.67) / 2, 3))


def test_sla_boundary(lake):
    lake.con.execute("UPDATE silver.service_requests SET resolution_hours = ? "
                     "WHERE sr_number = 'SR26-00000001'", [float(SLA_HOURS)])
    lake.con.execute("UPDATE silver.service_requests SET resolution_hours = ? "
                     "WHERE sr_number = 'SR26-00000004'", [SLA_HOURS + 0.01])
    build_all(lake.con)
    got = dict(lake.con.execute(
        f"SELECT sr_number, resolved_within_sla_count FROM {F} WHERE resolved_count = 1"
    ).fetchall())
    assert got == {"SR26-00000001": 1, "SR26-00000004": 0}


def test_keys_outside_dimensions_go_to_unknown(lake):
    build_all(lake.con)
    lake.con.execute("UPDATE silver.service_requests SET created_at = TIMESTAMP "
                     "'1990-01-01 09:00' WHERE sr_number = 'SR26-00000001'")
    lake.con.execute("UPDATE silver.service_requests SET community_area = 60 "
                     "WHERE sr_number = 'SR26-00000002'")
    res = build_fact_service_requests(lake.con)  # dims not rebuilt
    assert res.remapped == {"created_date_key": 1, "created_time_key": 0,
                            "closed_date_key": 0, "location_key": 1}
    for key, (dim, dim_key, _) in SR_DIMENSIONS.items():
        orphans = lake.con.execute(
            f"SELECT count(*) FROM {F} WHERE {key} NOT IN (SELECT {dim_key} FROM {dim})"
        ).fetchone()[0]
        assert orphans == 0, key


def test_grain_one_row_per_request_latest_version(lake):
    lake.write("chicago_311_requests",
               [{**SRS[1], "status": "Completed", "closed_date": "2026-01-05T12:00:00.000",
                 "last_modified_date": "2027-01-01T00:00:00.000"}],
               primary_key="sr_number", incremental_column="last_modified_date")
    service_requests.build(lake)
    build_all(lake.con)
    n, distinct = lake.con.execute(
        f"SELECT count(*), count(DISTINCT sr_number) FROM {F}").fetchone()
    assert n == distinct == 4
    assert lake.con.execute(
        f"SELECT status, closed_date_key, resolution_hours FROM {F} "
        "WHERE sr_number = 'SR26-00000002'").fetchone() == ("COMPLETED", 20260105, 48.0)


def test_missing_inputs():
    s = BronzeStore(":memory:")
    with pytest.raises(MissingInputError, match="silver.service_requests"):
        build_fact_service_requests(s.con)
    s.write("chicago_311_requests", SRS, primary_key="sr_number")
    service_requests.build(s)
    build_dim_date(s.con, date(2026, 1, 1), date(2026, 12, 31))
    with pytest.raises(MissingInputError, match="gold.dim_time, gold.dim_location"):
        build_fact_service_requests(s.con)
    s.close()


def test_build_all_skips_311_fact_without_locations():
    s = BronzeStore(":memory:")
    built = build_all(s.con)
    assert built.skipped["fact_service_requests"] == "needs locations"
    s.close()


def test_cli_gold_requests(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["gold", "requests", "--db", db]) == 1
    assert cli.main(["fixtures", "--db", db]) == 0
    assert cli.main(["silver", "--db", db]) == 0
    assert cli.main(["gold", "all", "--db", db]) == 0
    out = capsys.readouterr().out
    assert "gold.fact_service_requests: 4 rows" in out
    assert "rows on unknown members: {'closed_date_key': 2}" in out
    assert cli.main(["gold", "requests", "--db", db]) == 0
    assert "gold.fact_service_requests: 4 rows" in capsys.readouterr().out
