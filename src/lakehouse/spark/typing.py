"""Spark translation of the declarative silver column specs.

Mirrors :func:`lakehouse.silver.typing.typed_expr` kind by kind:

==============  ==============================================================
``text``        ``NULLIF(trim(raw), '')``
``upper``       ``upper(regexp_replace(raw, '\\s+', ' '))``
``code``        ``lpad(raw, width, '0')``
``int``         ``try_cast`` to DOUBLE, kept only when it is a whole number within the
                BIGINT range, as BIGINT
``double``      ``try_cast(raw AS DOUBLE)``; like DuckDB, single ``_`` between digits
                are digit separators (``1_000``)
``bool``        lower-cased raw value in the TRUE / FALSE lists, else NULL
``timestamp``   ``try_cast(raw AS TIMESTAMP_NTZ)`` (no time zone, like DuckDB)
==============  ==============================================================

The raw value is read from the JSON ``payload`` parsed as ``map<string,string>``, so
numbers and booleans arrive as their text, like DuckDB's ``payload->>'key'``.
"""

from __future__ import annotations

from collections.abc import Sequence

from lakehouse.silver.typing import FALSE_VALUES, TRUE_VALUES, Column
from lakehouse.spark import require_pyspark

require_pyspark()

from pyspark.sql import Column as SparkColumn  # noqa: E402
from pyspark.sql import DataFrame, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import MapType, StringType  # noqa: E402

MAP_COL = "_payload"

SPARK_TYPES = {
    "text": "string", "upper": "string", "code": "string", "int": "bigint",
    "double": "double", "bool": "boolean", "timestamp": "timestamp_ntz",
}


def with_payload_map(df: DataFrame, payload: str = "payload") -> DataFrame:
    """Add the parsed payload as ``_payload`` (``map<string,string>``)."""
    return df.withColumn(MAP_COL, F.from_json(F.col(payload),
                                              MapType(StringType(), StringType())))


def raw_value(col: Column) -> SparkColumn:
    """The trimmed raw value as text, NULL when missing or blank."""
    raw = F.trim(F.col(MAP_COL).getItem(col.raw))
    return F.when(raw != "", raw)


#: BIGINT range as doubles: [-2^63, 2^63). Spark saturates out-of-range casts to the
#: limits, DuckDB returns NULL; the explicit check keeps DuckDB's behaviour.
_BIGINT_MIN, _BIGINT_MAX_EXCL = -(2.0 ** 63), 2.0 ** 63


def _try_cast(column: SparkColumn, sql_type: str) -> SparkColumn:
    return column.try_cast(sql_type)


def _numeric_text(raw: SparkColumn) -> SparkColumn:
    """DuckDB accepts single underscores between digits as separators (``1_000``)."""
    return F.regexp_replace(raw, r"(?<=[0-9])_(?=[0-9])", "")


def typed_column(col: Column) -> SparkColumn:
    raw = raw_value(col)
    kind = col.kind
    if kind == "text":
        out = raw
    elif kind == "upper":
        out = F.upper(F.regexp_replace(raw, r"\s+", " "))
    elif kind == "code":
        out = F.lpad(raw, int(col.width), "0")
    elif kind == "int":
        as_double = _try_cast(_numeric_text(raw), "double")
        as_long = _try_cast(as_double, "bigint")
        in_range = (as_double >= _BIGINT_MIN) & (as_double < _BIGINT_MAX_EXCL)
        out = F.when(in_range & (as_double == _try_cast(as_long, "double")), as_long)
    elif kind == "double":
        out = _try_cast(_numeric_text(raw), "double")
    elif kind == "bool":
        low = F.lower(raw)
        out = (F.when(low.isin(*TRUE_VALUES), F.lit(True))
               .when(low.isin(*FALSE_VALUES), F.lit(False)))
    else:  # timestamp
        out = _try_cast(raw, "timestamp_ntz")
    return out.cast(SPARK_TYPES[kind]).alias(col.name)


def latest(df: DataFrame, incremental_column: str | None) -> DataFrame:
    """The newest version of each ``record_key``, ordered like bronze's ``__latest`` view:
    incremental column (as text), then ``ingested_at``, then ``ingest_seq``, newest first,
    NULLs last."""
    order = []
    if incremental_column:
        order.append(F.col(MAP_COL).getItem(incremental_column).desc_nulls_last())
    order += [F.col("ingested_at").desc_nulls_last(), F.col("ingest_seq").desc_nulls_last()]
    w = Window.partitionBy("record_key").orderBy(*order)
    return (df.withColumn("_rn", F.row_number().over(w))
              .where(F.col("_rn") == 1).drop("_rn"))


def typed_frame(df: DataFrame, columns: Sequence[Column], built_at) -> DataFrame:
    """Typed columns plus lineage, in the DuckDB silver column order."""
    return df.select(
        *[typed_column(c) for c in columns],
        F.col("record_key").cast("string").alias("record_key"),
        F.col("run_id").cast("string").alias("run_id"),
        F.col("ingested_at").cast("timestamp_ntz").alias("ingested_at"),
        F.lit(built_at).cast("timestamp_ntz").alias("silver_built_at"),
    )


def cast_failure_counts(df: DataFrame, columns: Sequence[Column]) -> dict[str, int]:
    """Per column: rows whose raw value was present but typed to NULL (non-zero only)."""
    aggs = [F.sum(F.when(raw_value(c).isNotNull() & typed_column(c).isNull(), 1)
                  .otherwise(0)).alias(c.name) for c in columns]
    row = df.agg(*aggs).collect()[0].asDict()
    return {name: int(n) for name, n in row.items() if n}
