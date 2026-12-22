"""A local Spark session configured to match the DuckDB silver semantics."""

from __future__ import annotations

from lakehouse.spark import require_pyspark

#: Session settings the transforms rely on.
SPARK_CONF = {
    # timestamps are naive (Chicago floating time), like DuckDB TIMESTAMP; with UTC as
    # the session zone nothing is shifted when timestamp_ntz values are written/read
    "spark.sql.session.timeZone": "UTC",
    # try_cast is used explicitly, so ANSI mode (the Spark 4 default) is fine either way
    "spark.sql.ansi.enabled": "true",
    "spark.ui.enabled": "false",
    "spark.sql.shuffle.partitions": "8",
}


def get_spark(app: str = "lakehouse", master: str = "local[*]"):
    """Get or create a SparkSession with :data:`SPARK_CONF` applied."""
    require_pyspark()
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app).master(master)
    for key, value in SPARK_CONF.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    for key, value in SPARK_CONF.items():  # an existing session gets them too
        if key != "spark.ui.enabled":
            spark.conf.set(key, value)
    spark.sparkContext.setLogLevel("ERROR")
    return spark
