"""Spark parity comparison and CLI wiring; runs without PySpark installed."""

import math

import pytest

from lakehouse import cli
from lakehouse.spark.compare import compare_rows

COLS = ["crime_id", "latitude", "record_key", "silver_built_at"]


def test_identical_rows_match_ignoring_build_time():
    duck = [(1, 41.8, "1", "t1"), (2, None, "2", "t1")]
    spark = [(2, None, "2", "t2"), (1, 41.8, "1", "t2")]  # order does not matter
    c = compare_rows("silver.crimes", COLS, duck, COLS, spark)
    assert c.identical and c.summary() == (
        "silver.crimes: Spark and DuckDB match (2 rows, 4 columns)")


def test_mismatches_missing_rows_and_columns_are_reported():
    duck = [(1, 41.8, "1", "t"), (2, 41.9, "2", "t"), (3, 1.0, "3", "t")]
    spark = [(1, 41.8000001, "1", "t"), (2, 41.9, "2", "t"), (4, 1.0, "4", "t")]
    c = compare_rows("silver.crimes", COLS, duck, COLS, spark)
    assert not c.identical
    assert c.only_in_duckdb == ["3"] and c.only_in_spark == ["4"]
    assert c.mismatches == [("1", "latitude", 41.8, 41.8000001)]
    assert c.summary() == ("silver.crimes: MISMATCH (1 rows only in DuckDB, "
                           "1 rows only in Spark, 1 differing values)")
    other = compare_rows("t", COLS, duck, ["crime_id", "record_key"], [(1, "1")])
    assert not other.columns_match and "columns differ" in other.summary()


def test_floats_compare_exactly_up_to_rounding_noise_and_nan_equals_nan():
    cols = ["x", "record_key"]
    same = compare_rows("t", cols, [(0.1 + 0.2, "a"), (math.nan, "b")],
                        cols, [(0.30000000000000004, "a"), (math.nan, "b")])
    assert same.identical
    assert not compare_rows("t", cols, [(1.0, "a")], cols, [(1.001, "a")]).identical
    assert not compare_rows("t", cols, [(None, "a")], cols, [(0.0, "a")]).identical


def test_cli_parses_the_spark_command():
    args = cli.build_parser().parse_args(
        ["spark", "crimes", "--export", "data/export", "--compare-db", "lh.duckdb",
         "--master", "local[2]", "--json"])
    assert (args.table, args.export, args.compare_db, args.master) == (
        "crimes", "data/export", "lh.duckdb", "local[2]")
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(["spark", "taxi_trips"])


def test_cli_without_pyspark_explains_how_to_install(monkeypatch, caplog):
    import lakehouse.spark as spark_pkg

    def missing():
        raise spark_pkg.SparkUnavailableError(
            'PySpark is not installed; install the extra with `pip install -e ".[spark]"`')

    monkeypatch.setattr(spark_pkg, "require_pyspark", missing)
    assert cli.main(["spark", "crimes"]) == 1
    assert 'pip install -e ".[spark]"' in caplog.text
