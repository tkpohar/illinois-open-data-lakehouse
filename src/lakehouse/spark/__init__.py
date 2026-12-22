"""PySpark implementation of silver transforms (the scale-out path).

The DuckDB silver layer runs in one process. For data that outgrows one machine, the
same declarative column specs (``lakehouse.silver.typing.Column``) are translated to
Spark: :mod:`lakehouse.spark.typing` builds Spark column expressions with the same
cleaning and ``TRY_CAST`` semantics, and :mod:`lakehouse.spark.crimes` builds
``silver.crimes`` from a bronze Parquet export (``lakehouse export``).

PySpark is an optional dependency: ``pip install -e ".[spark]"`` (and a Java 17+
runtime). Importing this package without it raises :class:`SparkUnavailableError` with
that hint. See ``docs/spark.md``.
"""

from __future__ import annotations


class SparkUnavailableError(ImportError):
    """PySpark (or Java) is not available."""


def require_pyspark():
    try:
        import pyspark  # noqa: F401
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise SparkUnavailableError(
            "PySpark is not installed; install the extra with "
            "`pip install -e \".[spark]\"` (needs Java 17+)") from exc
