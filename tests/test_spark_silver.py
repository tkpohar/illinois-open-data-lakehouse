"""silver.crimes on PySpark: parity with the DuckDB build, kind by kind.

Needs PySpark and Java (``pip install -e ".[spark]"``). Skipped when PySpark is not
installed, except under ``LAKEHOUSE_REQUIRE_SPARK=1`` (the CI `spark` job), where a
missing PySpark is an error rather than a skip.
"""

import json
import os
from datetime import datetime

import pytest

if os.environ.get("LAKEHOUSE_REQUIRE_SPARK") != "1":
    pytest.importorskip("pyspark")

from lakehouse import cli  # noqa: E402
from lakehouse.config import load_sources  # noqa: E402
from lakehouse.fixtures import load_fixtures  # noqa: E402
from lakehouse.silver.typing import Column, build_typed_table  # noqa: E402
from lakehouse.spark import crimes  # noqa: E402
from lakehouse.spark.compare import compare_rows, compare_with_reference  # noqa: E402
from lakehouse.spark.session import get_spark  # noqa: E402
from lakehouse.spark.typing import typed_column, with_payload_map  # noqa: E402
from lakehouse.storage.bronze import BronzeStore  # noqa: E402
from lakehouse.storage.export import export_source  # noqa: E402

SRC = load_sources()["chicago_crimes"]


@pytest.fixture(scope="module")
def spark():
    session = get_spark(app="lakehouse-tests", master="local[2]")
    yield session
    session.stop()


def _bronze(tmp_path, *batches):
    """Write record batches to bronze, export them; returns (db path, export dir)."""
    db, export = tmp_path / "lh.duckdb", tmp_path / "export"
    store = BronzeStore(db)
    try:
        for batch in batches:
            store.write("chicago_crimes", batch, primary_key="id",
                        incremental_column="updated_on")
        export_source(store, "chicago_crimes", export)
    finally:
        store.close()
    return str(db), export


# --- parity with DuckDB ---------------------------------------------------------------


def test_fixtures_match_the_duckdb_typing(spark, tmp_path):
    db, export = tmp_path / "lh.duckdb", tmp_path / "export"
    store = BronzeStore(db)
    try:
        load_fixtures(store)
        export_source(store, "chicago_crimes", export)
    finally:
        store.close()
    result = crimes.build(spark, export, tmp_path / "out")
    assert result.rows == 5 and result.cast_failures == {}
    written = spark.read.parquet(str(tmp_path / "out")).orderBy("record_key")
    c = compare_with_reference(written, str(db), "chicago_crimes", "silver.crimes",
                               crimes.COLUMNS)
    assert c.identical, (c.summary(), c.mismatches)
    types = dict(written.dtypes)
    assert (types["crime_id"], types["occurred_at"], types["arrest"], types["latitude"]) == (
        "bigint", "timestamp_ntz", "boolean", "double")
    assert written.columns[-4:] == ["record_key", "run_id", "ingested_at", "silver_built_at"]


NUMBERS = ["12", " 12.0 ", "12.5", "abc", "", "  ", "1e3", "NaN", "Infinity", "-7", "0x10",
           "1_000", "1__000", "+5", "9223372036854775807", "-9223372036854775808", "1e30",
           "007", ".5", "5.", "1,000"]
BOOLS = ["TRUE", "yes", "Y", "0", "maybe", "", "False", " t ", "N"]
TIMES = ["2025-12-30T22:15:00.000", "2025-12-30", "2025-02-30T00:00:00",
         "2025-12-30 22:15:00", "2025-10-10T14:02:11.000Z", "garbage", "2025-12-30T22:15",
         "2025-12-30T22:15:00.123456"]
CODES = ["486", "0486", "12345", " 4 ", "ab", "0"]
TEXTS = ["  theft  ", "a\tb\nc", "Äö ü", "x  y", "", "x"]


def _hostile_records():
    n = max(map(len, (NUMBERS, BOOLS, TIMES, CODES, TEXTS)))
    return [{"id": str(i + 1), "updated_on": "2026-01-01T00:00:00.000",
             "year": NUMBERS[i % len(NUMBERS)], "latitude": NUMBERS[(i + 5) % len(NUMBERS)],
             "arrest": BOOLS[i % len(BOOLS)], "date": TIMES[i % len(TIMES)],
             "iucr": CODES[i % len(CODES)], "primary_type": TEXTS[i % len(TEXTS)],
             "ward": 7 if i % 2 else 7.0, "domestic": bool(i % 2), "beat": 1234,
             "x_coordinate": None}
            for i in range(n)]


def test_hostile_values_match_duckdb_including_cast_failures(spark, tmp_path):
    db, export = _bronze(tmp_path, _hostile_records())
    frame, failures = crimes.transform(crimes.read_bronze(spark, export), SRC)
    c = compare_with_reference(frame, db, "chicago_crimes", "silver.crimes", crimes.COLUMNS)
    assert c.identical, (c.summary(), c.mismatches)
    import duckdb

    con = duckdb.connect(":memory:")
    con.execute(f"ATTACH '{db}' AS src (READ_ONLY)")
    con.execute("CREATE SCHEMA silver")
    duck = build_typed_table(con, "src.bronze.chicago_crimes__latest", "silver.crimes",
                             crimes.COLUMNS)
    assert failures == duck.cast_failures
    assert failures["year"] > 0 and failures["occurred_at"] > 0


def test_latest_version_per_key_follows_bronze_order(spark, tmp_path):
    older_batch = [{"id": "1", "year": "2001", "updated_on": "2026-02-01T00:00:00.000"},
                   {"id": "2", "year": "2002", "updated_on": "2025-01-01T00:00:00.000"},
                   {"id": "3", "year": "2003"}]
    newer_batch = [{"id": "1", "year": "1999", "updated_on": "2026-01-01T00:00:00.000"},
                   {"id": "2", "year": "2020", "updated_on": "2026-01-01T00:00:00.000"},
                   {"id": "3", "year": "2030"},
                   {"id": "3", "year": "2031"}]  # same batch: the later record wins
    db, export = _bronze(tmp_path, older_batch, newer_batch)
    frame, _ = crimes.transform(crimes.read_bronze(spark, export), SRC)
    years = {r["record_key"]: r["year"] for r in frame.collect()}
    # id 1: the newer updated_on wins although it arrived in the older batch
    assert years == {"1": 2001, "2": 2020, "3": 2031}
    c = compare_with_reference(frame, db, "chicago_crimes", "silver.crimes", crimes.COLUMNS)
    assert c.identical, c.mismatches


# --- kinds ----------------------------------------------------------------------------


@pytest.mark.parametrize("kind, width, raw, expected", [
    ("text", None, "  a b  ", "a b"),
    ("text", None, "   ", None),
    ("upper", None, " theft \t of  car ", "THEFT OF CAR"),
    ("code", 4, "486", "0486"),
    ("code", 4, "12345", "1234"),  # lpad truncates, like DuckDB
    ("int", None, "12.0", 12),
    ("int", None, "12.5", None),
    ("int", None, "1_000", 1000),
    ("int", None, "9223372036854775807", None),  # 2^63 as a double is out of range
    ("double", None, "1e3", 1000.0),
    ("double", None, "abc", None),
    ("bool", None, "Yes", True),
    ("bool", None, "f", False),
    ("bool", None, "maybe", None),
    ("timestamp", None, "2025-12-30T22:15:00.000", datetime(2025, 12, 30, 22, 15)),
    ("timestamp", None, "2025-02-30", None),
])
def test_typed_column_kinds(spark, kind, width, raw, expected):
    col = Column("v", "v", kind, width=width)
    df = with_payload_map(spark.createDataFrame([(json.dumps({"v": raw}),)], ["payload"]))
    assert df.select(typed_column(col)).collect()[0]["v"] == expected


def test_json_numbers_and_booleans_are_read_as_their_text(spark):
    df = with_payload_map(spark.createDataFrame(
        [(json.dumps({"n": 7.0, "b": True, "i": 42}),)], ["payload"]))
    row = df.select(typed_column(Column("n", "n", "int")),
                    typed_column(Column("b", "b", "bool")),
                    typed_column(Column("i", "i", "code", width=4))).collect()[0]
    assert (row["n"], row["b"], row["i"]) == (7, True, "0042")


def test_a_changed_value_is_caught_by_the_comparison(spark, tmp_path):
    db, export = _bronze(tmp_path, [{"id": "1", "year": "2001"}, {"id": "2", "year": "2002"}])
    frame, _ = crimes.transform(crimes.read_bronze(spark, export), SRC)
    rows = [tuple(r) for r in frame.collect()]
    year = frame.columns.index("year")
    tampered = [rows[0][:year] + (1900,) + rows[0][year + 1:], rows[1]]
    good = compare_with_reference(frame, db, "chicago_crimes", "silver.crimes",
                                   crimes.COLUMNS)
    assert good.identical
    bad = compare_rows("silver.crimes", good.duckdb_columns, rows, frame.columns, tampered)
    assert bad.mismatches == [("1", "year", 2001, 1900)]


# --- CLI ------------------------------------------------------------------------------


def test_cli_builds_compares_and_reports(spark, tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["run", "--fixtures", "--db", db, "--no-alerts"]) == 0
    assert cli.main(["export", "chicago_crimes", "--db", db, "--out",
                     str(tmp_path / "export")]) == 0
    capsys.readouterr()
    out = tmp_path / "spark-out"
    assert cli.main(["spark", "crimes", "--export", str(tmp_path / "export"), "--out",
                     str(out), "--compare-db", db, "--master", "local[2]", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["rows"] == 5 and payload["comparison"]["identical"] is True
    assert payload["comparison"]["summary"].endswith("match (5 rows, 25 columns)")
    assert list(out.glob("*.parquet"))


def test_cli_missing_export_is_an_error(spark, tmp_path, caplog):
    assert cli.main(["spark", "crimes", "--export", str(tmp_path / "none"), "--out",
                     str(tmp_path / "o"), "--master", "local[2]"]) == 1
    assert "run `lakehouse export chicago_crimes` first" in caplog.text
