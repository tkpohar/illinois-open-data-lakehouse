"""``silver.crimes`` on Spark, from a bronze Parquet export.

Input: ``<export dir>/bronze/chicago_crimes/`` as written by ``lakehouse export`` (all
versions of every record, partitioned by ``ingest_date``). Output: Parquet with the same
columns, types and rows as the DuckDB ``silver.crimes`` (see :func:`compare_with_duckdb`).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from lakehouse.config import SourceConfig, load_sources
from lakehouse.silver import crimes as duck_crimes
from lakehouse.spark import require_pyspark

require_pyspark()

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from lakehouse.spark.typing import (  # noqa: E402
    cast_failure_counts,
    latest,
    typed_frame,
    with_payload_map,
)

log = logging.getLogger(__name__)

SOURCE = duck_crimes.SOURCE
TABLE = duck_crimes.TABLE
COLUMNS = duck_crimes.COLUMNS


@dataclass
class SparkBuildResult:
    table: str
    rows: int
    cast_failures: dict[str, int] = field(default_factory=dict)
    output: Path | None = None
    built_at: datetime | None = None
    frame: Any = None  # the result DataFrame (not written when output is None)


def bronze_path(export_dir: Path | str, source: str = SOURCE) -> Path:
    return Path(export_dir) / "bronze" / source


def read_bronze(spark: SparkSession, export_dir: Path | str, source: str = SOURCE
                ) -> DataFrame:
    path = bronze_path(export_dir, source)
    if not path.exists():
        raise FileNotFoundError(
            f"No bronze export at {path}; run `lakehouse export {source}` first")
    return spark.read.parquet(str(path))


def transform(bronze: DataFrame, src: SourceConfig | None = None,
              built_at: datetime | None = None) -> tuple[DataFrame, dict[str, int]]:
    """Latest version per crime, typed by the ``silver.crimes`` column spec.

    Returns the typed frame (ordered by ``record_key``) and the cast failures."""
    src = src or load_sources()[SOURCE]
    built_at = built_at or datetime.now(timezone.utc).replace(tzinfo=None)
    newest = latest(with_payload_map(bronze), src.incremental_column).cache()
    failures = cast_failure_counts(newest, COLUMNS)
    return typed_frame(newest, COLUMNS, built_at).orderBy("record_key"), failures


def build(spark: SparkSession, export_dir: Path | str, out: Path | str | None = None,
          src: SourceConfig | None = None) -> SparkBuildResult:
    """Build ``silver.crimes`` from the bronze export; write Parquet to ``out`` if given."""
    built_at = datetime.now(timezone.utc).replace(tzinfo=None)
    frame, failures = transform(read_bronze(spark, export_dir), src, built_at)
    rows = frame.count()
    if out is not None:
        frame.write.mode("overwrite").parquet(str(out))
    log.info("Built %s on Spark: %d rows, %d cast failures", TABLE, rows,
             sum(failures.values()), extra={"table": TABLE, "rows": rows,
                                             "cast_failures": failures})
    return SparkBuildResult(TABLE, rows, failures, Path(out) if out else None, built_at,
                            frame)
