# Referential integrity: silver → reference data

Silver tables carry codes, such as community areas and police districts, that are only
meaningful if they exist in the [reference tables](reference-data.md). A crime in
community area 0, or a 311 request in district 99, joins to nothing, and those rows
silently disappear from any report that joins on the code. Referential-integrity
checks catch these **orphans**.

## The `references` expectation

```python
from lakehouse.quality.expectations import references

references("silver.crimes", "community_area", "reference.community_areas")
references("silver.service_requests", "police_district", "reference.police_districts",
           "district", severity="warn")
```

A row fails when its value is **not NULL** and does not appear among the reference
table's **non-NULL** keys. Missing values are a `not_null` concern, not an integrity one.
Comparing only against non-NULL keys matters: with plain `NOT IN`, a single NULL in the
reference column would make every row pass. The sample lists up to five distinct orphan
values. `mostly` and `severity` work as for every [expectation](data-quality.md).

**Reference table not loaded yet.** If the reference table does not exist (no
`lakehouse seed` yet), the check is **skipped**, not failed. It shows as skipped in
`lakehouse dq` output and is stored as `skipped` in
[results history](dq-results.md). A missing *column* is still an error.

## Checks in the suites

| Silver column | Reference | Severity | Why |
|---|---|---|---|
| `silver.crimes.community_area` | `reference.community_areas` | **error** | all 77 areas are seeded; anything else is a bad code |
| `silver.crimes.district` | `reference.police_districts` | warn | historical crimes legitimately carry districts 13, 21 and 23, retired in 2012 and deliberately not seeded |
| `silver.service_requests.community_area` | `reference.community_areas` | **error** | as above |
| `silver.service_requests.police_district` | `reference.police_districts.district` | warn | as above |
| `silver.taxi_trips.pickup_community_area` | `reference.community_areas` | **error** | as above |
| `silver.taxi_trips.dropoff_community_area` | `reference.community_areas` | **error** | as above |

Community areas also have an `in_range` 1–77 check. The two overlap on purpose. The
range check works without seeds, and the integrity check keeps working if the reference
data ever changes. An out-of-range area fails both.

```
$ lakehouse dq silver.crimes
silver.crimes: 11/12 expectations passed (1 warning(s))
  WARN references:district->reference.police_districts: 3/5000 rows (0.06%), allowed 0.00% e.g. 13, 21
```

With the [silver DQ gate](severity.md) (`lakehouse silver --dq-gate`), an orphan
community area fails the build step and skips its dependents. An unknown district is
only reported.

## Finding orphans by hand

```sql
SELECT district, count(*) FROM silver.crimes
WHERE district IS NOT NULL
  AND district NOT IN (SELECT district FROM reference.police_districts)
GROUP BY 1 ORDER BY 2 DESC;
```
