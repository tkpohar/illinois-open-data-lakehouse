# Scale-out path: silver on PySpark

The lakehouse runs on DuckDB in a single process, which is plenty for the sample data
and for years of Chicago crimes on one machine. For data that outgrows one machine,
`silver.crimes` also has a **PySpark implementation** that produces the same table from
the same declarative column spec, on a Spark cluster or locally.

```bash
pip install -e ".[spark]"                       # PySpark 4; needs Java 17+
lakehouse run --fixtures --db lh.duckdb
lakehouse export chicago_crimes --db lh.duckdb --out data/export
lakehouse spark crimes --export data/export --out data/spark/silver/crimes --compare-db lh.duckdb
```

```
silver.crimes: 5 rows, 0 cast failures -> data/spark/silver/crimes
silver.crimes: Spark and DuckDB match (5 rows, 25 columns)
```

## How it fits

```
bronze (DuckDB) --lakehouse export--> Parquet, partitioned by ingest_date
                                         |
                                         v
                       lakehouse spark crimes (PySpark)
                                         |
                                         v
                    silver.crimes as Parquet (same columns, types, rows)
```

- **Input:** the bronze Parquet export (`<export>/bronze/chicago_crimes/`, all versions of
  every record; see [parquet-export.md](parquet-export.md)). On a cluster this would be
  object storage written by the export or by the ingestion itself.
- **Latest version per crime:** a window over `record_key` ordered like bronze's
  `__latest` view: the incremental column (`updated_on`, compared as text), then
  `ingested_at`, then `ingest_seq`, newest first, NULLs last.
- **Typing:** `lakehouse.spark.typing` translates each `Column` of
  `lakehouse.silver.crimes.COLUMNS` into a Spark expression. There is one spec and two
  engines, so adding a column to the spec changes both.
- **Output:** Parquet with the DuckDB column order: the typed columns, then `record_key`,
  `run_id`, `ingested_at`, `silver_built_at`. Timestamps are `timestamp_ntz` (no time
  zone, like DuckDB's `TIMESTAMP`).

## Same semantics as DuckDB

| Kind | DuckDB | Spark |
|---|---|---|
| raw value | `NULLIF(trim(payload->>'key'), '')` | `from_json(payload, map<string,string>)['key']`, trimmed, blank → NULL |
| `text` / `upper` / `code` | `trim` / `upper(regexp_replace(.., '\s+', ' '))` / `lpad(.., width, '0')` | the same functions |
| `int` | `TRY_CAST` to DOUBLE, whole numbers only, to BIGINT | `try_cast` the same way, plus an explicit BIGINT range check, because Spark saturates out-of-range casts where DuckDB returns NULL |
| `double` | `TRY_CAST(.. AS DOUBLE)` | `try_cast`, after removing single `_` between digits, because DuckDB accepts `1_000` |
| `bool` | lower-cased value in the true / false lists | the same lists |
| `timestamp` | `TRY_CAST(.. AS TIMESTAMP)` | `try_cast(.. AS TIMESTAMP_NTZ)`, session time zone UTC |
| cast failures | raw value present, typed value NULL | the same count per column |

`try_cast` is used throughout, so Spark's ANSI mode (on by default in Spark 4) never turns
a bad value into a failed job; bad values become NULL and are counted, as in DuckDB.

## Verified parity

`lakehouse spark crimes --compare-db DB` rebuilds the DuckDB typing step in memory from
`DB`'s bronze (opened read-only, without the later geo cleanup that also writes to
`silver.crimes`) and compares row by row on `record_key`: same columns in the same
order, same keys, same values (floats equal up to rounding noise, NaN equals NaN).
Differences are listed and the exit code is 1.

`tests/test_spark_silver.py` checks parity on:
- the fixtures;
- a set of hostile values: blanks, `12.0` versus `12.5`, `1_000`, `1__000`, `NaN`,
  `Infinity`, `1e30`, the BIGINT limits, hex, thousands separators, impossible dates,
  `Z` suffixes, date-only and space-separated timestamps, over-long codes, tabs and
  newlines in text, JSON numbers and booleans;
- the cast-failure counts;
- the latest-version rules;
- every kind on its own.

It runs in the CI `spark` job (Java 21, PySpark 4) with `LAKEHOUSE_REQUIRE_SPARK=1`, so a
missing PySpark fails the job instead of skipping the tests. In the other jobs, where
PySpark is not installed, those tests are skipped; `tests/test_spark_compare.py` (the
comparison and the CLI) runs everywhere.

## Limits

- Only `silver.crimes` has a Spark implementation. `silver.service_requests` and
  `silver.taxi_trips` add derived columns written in DuckDB SQL, and those would need
  their own Spark translations.
- The Spark build is a **full** rebuild; the incremental (watermark) build exists only on
  DuckDB ([silver-incremental.md](silver-incremental.md)).
- Geo cleanup ([geo-cleanup.md](geo-cleanup.md)), the quality checks and gold stay on
  DuckDB. They can read the Spark output with `read_parquet`.
- Java's `\s` also matches the vertical tab, while DuckDB's (RE2) does not. A vertical
  tab inside an `upper` value is therefore collapsed only on Spark.
- Tested on `local[2]`; it has not been run on a multi-node cluster from this project.
