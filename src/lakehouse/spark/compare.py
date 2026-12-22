"""Parity check: a Spark-built silver table against the DuckDB one."""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import duckdb

#: Columns that legitimately differ between two builds.
IGNORED = ("silver_built_at",)


@dataclass
class Comparison:
    table: str
    duckdb_rows: int
    spark_rows: int
    columns_match: bool
    only_in_duckdb: list[str] = field(default_factory=list)  # record keys
    only_in_spark: list[str] = field(default_factory=list)
    # (record key, column, DuckDB value, Spark value)
    mismatches: list[tuple[str, str, Any, Any]] = field(default_factory=list)
    duckdb_columns: list[str] = field(default_factory=list)
    spark_columns: list[str] = field(default_factory=list)

    @property
    def identical(self) -> bool:
        return (self.columns_match and not self.only_in_duckdb and not self.only_in_spark
                and not self.mismatches)

    def summary(self) -> str:
        if self.identical:
            return (f"{self.table}: Spark and DuckDB match ({self.spark_rows} rows, "
                    f"{len(self.spark_columns)} columns)")
        parts = []
        if not self.columns_match:
            parts.append("columns differ")
        if self.only_in_duckdb:
            parts.append(f"{len(self.only_in_duckdb)} rows only in DuckDB")
        if self.only_in_spark:
            parts.append(f"{len(self.only_in_spark)} rows only in Spark")
        if self.mismatches:
            parts.append(f"{len(self.mismatches)} differing values")
        return f"{self.table}: MISMATCH ({', '.join(parts)})"


def _same(a: Any, b: Any) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        if math.isnan(a) and math.isnan(b):
            return True
        return a == b or math.isclose(a, b, rel_tol=1e-12, abs_tol=0.0)
    return a == b


def compare_rows(table: str, duck_cols: Sequence[str], duck_rows: Sequence[tuple],
                 spark_cols: Sequence[str], spark_rows: Sequence[tuple],
                 key: str = "record_key", ignore: Sequence[str] = IGNORED) -> Comparison:
    cols = [c for c in duck_cols if c not in ignore]
    out = Comparison(table, len(duck_rows), len(spark_rows),
                     list(duck_cols) == list(spark_cols),
                     duckdb_columns=list(duck_cols), spark_columns=list(spark_cols))
    if not out.columns_match:
        return out
    ki = list(duck_cols).index(key)
    duck = {r[ki]: r for r in duck_rows}
    spark = {r[ki]: r for r in spark_rows}
    out.only_in_duckdb = sorted(set(duck) - set(spark))
    out.only_in_spark = sorted(set(spark) - set(duck))
    idx = {c: list(duck_cols).index(c) for c in cols}
    for k in sorted(set(duck) & set(spark)):
        for c, i in idx.items():
            if not _same(duck[k][i], spark[k][i]):
                out.mismatches.append((k, c, duck[k][i], spark[k][i]))
    return out


def compare_with_duckdb(frame, con: duckdb.DuckDBPyConnection, table: str) -> Comparison:
    """Compare a Spark DataFrame with ``table`` in DuckDB, row by row on ``record_key``."""
    cur = con.execute(f"SELECT * FROM {table}")
    duck_cols = [d[0] for d in cur.description]
    duck_rows = cur.fetchall()
    spark_cols = frame.columns
    spark_rows = [tuple(r) for r in frame.collect()]
    return compare_rows(table, duck_cols, duck_rows, spark_cols, spark_rows)


def duckdb_typed_reference(db: str, source: str, table: str, columns) -> tuple[
        list[str], list[tuple]]:
    """The DuckDB typing step alone (no geo cleanup or other later transforms), rebuilt
    in memory from ``db``'s bronze ``__latest`` view, which is opened read-only."""
    from lakehouse.silver.typing import build_typed_table

    con = duckdb.connect(":memory:")
    try:
        con.execute(f"ATTACH '{db}' AS src (READ_ONLY)")
        schema, name = table.split(".")
        con.execute(f"CREATE SCHEMA {schema}")
        build_typed_table(con, f"src.bronze.{source}__latest", f"{schema}.{name}", columns)
        cur = con.execute(f"SELECT * FROM {schema}.{name} ORDER BY record_key")
        return [d[0] for d in cur.description], cur.fetchall()
    finally:
        con.close()


def compare_with_reference(frame, db: str, source: str, table: str, columns) -> Comparison:
    duck_cols, duck_rows = duckdb_typed_reference(db, source, table, columns)
    return compare_rows(table, duck_cols, duck_rows, frame.columns,
                        [tuple(r) for r in frame.collect()])
