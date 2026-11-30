import json
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from lakehouse import cli
from lakehouse.quality.profile import category, format_profile, profile_table, resolve_table
from lakehouse.silver import taxi_trips
from lakehouse.storage.bronze import BronzeStore

FIX = Path(__file__).parent / "fixtures"


@pytest.fixture
def con():
    c = duckdb.connect()
    c.execute("CREATE SCHEMA s")
    c.execute('CREATE TABLE s.t (id INTEGER, amount DOUBLE, name VARCHAR, flag BOOLEAN, '
              'ts TIMESTAMP, tags VARCHAR[], doc JSON, "odd col" INTEGER)')
    c.executemany("INSERT INTO s.t VALUES (?, ?, ?, ?, ?, ?, ?, ?)", [
        (1, 10.0, "a", True, datetime(2026, 1, 1), ["x"], '{"k": 1}', 1),
        (2, -5.0, "bb", False, datetime(2026, 1, 3), [], '{"k": 2}', 1),
        (3, 0.0, "a", True, None, None, None, 1),
        (4, None, "", None, datetime(2026, 1, 2), ["y", "z"], '{}', 2),
    ])
    yield c
    c.close()


def cols(p):
    return {c.name: c for c in p.columns}


@pytest.mark.parametrize("sql_type, expected", [
    ("INTEGER", "numeric"), ("BIGINT", "numeric"), ("DOUBLE", "numeric"),
    ("DECIMAL(18,3)", "numeric"), ("TIMESTAMP", "temporal"), ("DATE", "temporal"),
    ("TIMESTAMP WITH TIME ZONE", "temporal"), ("BOOLEAN", "boolean"), ("VARCHAR", "text"),
    ("JSON", "json"), ("VARCHAR[]", "nested"), ("STRUCT(a INTEGER)", "nested"),
    ("BLOB", "other"),
])
def test_category(sql_type, expected):
    assert category(sql_type) == expected


def test_profile_all_categories(con):
    p = profile_table(con, "s.t")
    assert (p.table, p.rows, p.total_rows, p.sampled) == ("s.t", 4, 4, False)
    c = cols(p)
    amt = c["amount"]
    assert (amt.count, amt.nulls, amt.null_share, amt.distinct) == (3, 1, 0.25, 3)
    assert amt.stats["min"] == -5.0 and amt.stats["max"] == 10.0
    assert amt.stats["zeros"] == 1 and amt.stats["negatives"] == 1
    assert amt.stats["p50"] == 0.0 and amt.stats["mean"] == pytest.approx(1.6667)
    name = c["name"]
    assert name.stats["empty"] == 1 and name.stats["min_length"] == 0
    assert name.stats["max_length"] == 2 and name.top[0] == ("a", 2)
    flag = c["flag"]
    assert (flag.stats["true"], flag.stats["false"], flag.nulls) == (2, 1, 1)
    ts = c["ts"]
    assert ts.stats == {"min": datetime(2026, 1, 1), "max": datetime(2026, 1, 3)}
    assert c["tags"].distinct is None and c["tags"].top == [] and c["tags"].nulls == 1
    assert c["doc"].top == [] and c["doc"].stats["max_length"] == 8
    assert c["odd col"].top == [(1, 3), (2, 1)]  # quoted identifier works


def test_top_limit_and_ordering(con):
    p = profile_table(con, "s.t", top=1)
    assert cols(p)["odd col"].top == [(1, 3)]
    assert all(c.top == [] for c in profile_table(con, "s.t", top=0).columns)


def test_column_filter(con):
    p = profile_table(con, "s.t", columns=["name", "id"])
    assert [c.name for c in p.columns] == ["id", "name"]  # table order
    with pytest.raises(ValueError, match="no column"):
        profile_table(con, "s.t", columns=["nope"])


def test_sampling(con):
    con.execute("CREATE TABLE s.big AS SELECT range AS n FROM range(1000)")
    p = profile_table(con, "s.big", sample=100)
    assert p.sampled and p.rows == 100 and p.total_rows == 1000
    again = profile_table(con, "s.big", sample=100)
    assert cols(again)["n"].stats == cols(p)["n"].stats  # repeatable seed
    assert not profile_table(con, "s.big", sample=5000).sampled


def test_resolve_table(con):
    assert resolve_table(con, "t") == "s.t"
    con.execute("CREATE SCHEMA r")
    con.execute("CREATE TABLE r.t (x INTEGER)")
    with pytest.raises(ValueError, match="ambiguous: r.t, s.t"):
        resolve_table(con, "t")
    with pytest.raises(ValueError, match="No table"):
        resolve_table(con, "s.nope")
    with pytest.raises(ValueError, match="No table"):
        resolve_table(con, 'x"; DROP TABLE s.t; --')


def test_empty_table(con):
    con.execute("CREATE TABLE s.e (x INTEGER, y VARCHAR)")
    p = profile_table(con, "s.e")
    assert p.rows == 0 and all(c.null_share == 0 and c.top == [] for c in p.columns)
    assert "all null" in format_profile(p)


def test_format_and_json(con):
    p = profile_table(con, "s.t")
    text = format_profile(p)
    assert text.startswith("s.t: 4 rows")
    line = next(x for x in text.splitlines() if x.startswith("amount"))
    assert "25.0%" in line and "min -5.0" in line and "max 10.0" in line
    assert "true 2  false 1" in text
    d = p.to_dict()
    json.dumps(d)
    assert d["columns"][2]["top"][0] == {"value": "a", "count": 2}


def test_profile_silver_table():
    s = BronzeStore(":memory:")
    s.write("chicago_taxi_trips", json.loads((FIX / "chicago_taxi_sample.json").read_text()),
            primary_key="trip_id")
    taxi_trips.build(s)
    c = cols(profile_table(s.con, "taxi_trips"))
    assert c["fare"].stats["negatives"] == 1
    assert c["is_outlier"].stats == {"true": 2, "false": 2}
    assert c["pickup_census_tract"].null_share == 0.75
    s.close()


def test_cli_profile(tmp_path, capsys):
    db = tmp_path / "lh.duckdb"
    s = BronzeStore(db)
    s.write("chicago_taxi_trips", json.loads((FIX / "chicago_taxi_sample.json").read_text()),
            primary_key="trip_id")
    taxi_trips.build(s)
    s.close()
    assert cli.main(["profile", "silver.taxi_trips", "--db", str(db), "--columns", "fare"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("silver.taxi_trips: 4 rows") and "fare" in out
    assert cli.main(["profile", "taxi_trips", "--db", str(db), "--json", "--top", "1"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["table"] == "silver.taxi_trips" and len(data["columns"]) > 20
    assert cli.main(["profile", "nope", "--db", str(db)]) == 1
