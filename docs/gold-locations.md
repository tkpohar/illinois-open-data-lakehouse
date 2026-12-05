# Gold: location dimensions

The second set of gold dimensions describes **where**. Silver tables locate records by
three overlapping geographies: community area, police district and City Council ward.

```bash
lakehouse seed                  # reference tables are required
lakehouse silver                # silver tables contribute the combinations that occur
lakehouse gold locations
```

```
gold.dim_community_area: 78 rows
gold.dim_police_district: 25 rows
gold.dim_ward: 51 rows
gold.dim_location: 4210 rows
  from: silver.crimes, silver.service_requests, silver.taxi_trips
  districts in silver but not in the seed: [13, 21, 23]
```

## Single-geography dimensions

Each has an **unknown member** with key `-1`, like the [date and time
dimensions](gold-dates.md).

| Table | Rows | Key | Source |
|---|---|---|---|
| `gold.dim_community_area` | 77 + unknown | `community_area_key` = area number | `reference.community_areas` |
| `gold.dim_police_district` | current + extra + unknown | `district_key` = district number | `reference.police_districts`, plus any other district 1–99 that occurs in silver |
| `gold.dim_ward` | 50 + unknown | `ward_key` = ward number | generated (wards 1–50) |

**Districts that aren't in the seed.** Historical crimes carry districts retired in
2012 (13, 21, 23), which the seed deliberately omits ([reference data](reference-data.md)).
They still get a dimension row, so those crimes stay countable. The row has
`is_current = FALSE` and the name `District 13 (not current)` rather than a guessed name.
The [integrity checks](referential-integrity.md) report them as warnings.

Names are the **current** reference names (Type 1). The full history of renames lives in
the SCD2 tables (`reference.*_history`, see [SCD2](scd2.md)) for point-in-time questions.

## `gold.dim_location`

A combined dimension with one row per **(community area, district, ward) combination
that actually occurs** in silver, plus the all-unknown row. A fact needs one key instead
of three, and analysts get all three names in one join.

The key is computed from the parts, so fact builds need no lookup:

```
location_key = community_area * 10000 + district * 100 + ward
```

| Part | Valid range | Unknown, missing or invalid → |
|---|---|---|
| community area | 1–77 | 0 |
| district | 1–99 | 0 |
| ward | 1–50 | 0 |

Examples: area 8, district 18, ward 42 → `81842`. A taxi pickup in area 76 with no district
or ward → `760000`. Nothing known → `0`. Fact builds use
`lakehouse.gold.locations.location_key_sql(area, district, ward)`, which applies exactly
these rules, so every fact row joins. A test checks this for every silver table.

| Column | Meaning |
|---|---|
| `location_key` | computed key (above) |
| `community_area`, `community_area_name` | number (NULL if unknown) and name (`Unknown`) |
| `district`, `district_name`, `district_is_current` | as above. `district_is_current` is FALSE for districts not in the seed |
| `ward`, `ward_name` | as above |
| `community_area_key`, `district_key`, `ward_key` | keys into the single-geography dimensions (`-1` when unknown) |

Which columns feed the combinations:

| Silver table | Community area | District | Ward |
|---|---|---|---|
| `silver.crimes` | `community_area` | `district` | `ward` |
| `silver.service_requests` | `community_area` | `police_district` | `ward` |
| `silver.taxi_trips` | `pickup_community_area` and `dropoff_community_area` | — | — |

Silver tables that haven't been built yet are skipped. The build needs only the
reference tables, and everything is written in one transaction.
