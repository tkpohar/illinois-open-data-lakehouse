# Data profiling

`lakehouse profile <table>` gives a quick statistical picture of any table, whether bronze,
silver, reference or quality. Use it to explore a new source, to choose thresholds for
[expectations](data-quality.md), or to see what changed after an ingestion.

```bash
lakehouse profile silver.taxi_trips
lakehouse profile taxi_trips                   # schema optional when the name is unambiguous
lakehouse profile silver.crimes --columns primary_type arrest latitude
lakehouse profile silver.crimes --sample 100000 --top 10
lakehouse profile reference.community_areas --json
```

```
silver.taxi_trips: 4 rows

column                     type            nulls   null%  distinct  summary
---------------------------------------------------------------------------
trip_seconds               BIGINT              0    0.0%         4  min 60  p50 750.0  max 2640  mean 1050.0
fare                       DOUBLE              0    0.0%         4  min -8.0  p50 28.875  max 60.0  mean 27.4375
pickup_census_tract        VARCHAR             3   75.0%         1  length 11..11  top: 17031081500 (1)
payment_type               VARCHAR             0    0.0%         3  length 4..11  top: CREDIT CARD (2), CASH (1), DISPUTE (1)
avg_speed_mph              DOUBLE              0    0.0%         4  min 12.0  p50 19.205  max 1800.0  mean 462.6025
is_outlier                 BOOLEAN             0    0.0%         2  true 2  false 2  top: False (2), True (2)
...
```

(This is the profile of the synthetic taxi test fixture. The negative fare and the
1,800 mph trip are its deliberate outliers.)

## What is computed

All statistics come from **one pass** over the table (or the sample), plus one small
query per column for the most frequent values.

| Applies to | Statistics |
|---|---|
| every column | type, non-null count, nulls, null share, distinct values |
| numbers | min, max, mean, sample standard deviation, 25th / 50th / 75th percentiles, zeros, negatives |
| dates and timestamps | min, max |
| text | min / max / mean length, empty strings |
| booleans | true and false counts |
| JSON | count, nulls, length statistics (no distinct count or top values) |
| lists / structs | count and nulls only |
| all except JSON and nested | the `--top` (default 5) most frequent non-null values, ties broken by value |

`--json` prints everything, including the stats the table view leaves out (percentiles,
standard deviation, zeros, …).

## Options

| Option | Effect |
|---|---|
| `--columns A B …` | profile only these columns (kept in table order) |
| `--top N` | number of most frequent values per column (`0` = none) |
| `--sample N` | profile a reservoir sample of N rows with a fixed seed, so repeated runs agree. The header shows `(sample of <total>)`. Samples larger than the table profile the whole table |
| `--json` | machine-readable output |

Table names are looked up in `information_schema`. An ambiguous bare name, such as a
`crimes` table in two schemas, is rejected with the candidates listed, and identifiers
are quoted, so unusual column names work.

## In code

```python
from lakehouse.quality.profile import profile_table, format_profile

p = profile_table(con, "silver.crimes", columns=["latitude"], top=3, sample=50_000)
p.columns[0].null_share, p.columns[0].stats["p50"]
print(format_profile(p))
```
