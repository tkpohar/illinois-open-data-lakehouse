# Gold: crime-type dimension

`gold.dim_crime_type` describes **what** a crime was: its IUCR code, primary type,
description, FBI code and a category for analysis (violent, property, other).

```bash
lakehouse silver crimes
lakehouse gold crime-types
```

```
gold.dim_crime_type: 412 rows (other=231, property=74, unclassified=9, violent=97)
  9 crime type(s) without an FBI code
```

## Grain and key

**One row per (IUCR code, primary type, description) combination** that occurs in
`silver.crimes`, plus an unknown member.

IUCR (Illinois Uniform Crime Reporting) codes are the natural identifier, but the same
code can appear with different descriptions over the years, and records without an IUCR
still have a primary type. Using the combination keeps every distinct label and still
lets you group by IUCR or primary type.

`crime_type_key` is computed from the three values: the first 15 hex digits of
`md5("iucr|primary_type|description")` as a BIGINT. Facts compute it with
`lakehouse.gold.crime_types.crime_type_key_sql(...)`, with no lookup table. The key is
the same on every rebuild and in every DuckDB version, because it doesn't use the
engine's internal `hash()`. A crime with all three values missing gets the unknown
member `-1`.

| Column | Meaning |
|---|---|
| `crime_type_key` | computed key (above) |
| `iucr`, `primary_type`, `description` | the combination |
| `fbi_code` | the FBI code most often reported for the combination (normalised: `6` → `06`) |
| `fbi_code_variants` | how many different FBI codes the combination's records carry (usually 1) |
| `fbi_description`, `ucr_part` | from the FBI code table below; Part I = index offences |
| `is_index_crime` | `ucr_part = 'I'` (NULL without an FBI code) |
| `category` | `violent`, `property`, `other` or `unclassified` |
| `category_source` | `fbi_code`, `primary_type` or `none`: which rule set the category |
| `occurrences` | crimes with this combination at build time |

## Categories

The category comes from the **FBI code** whenever there is one:

| FBI code | Description | UCR part | Category |
|---|---|---|---|
| `01A` | Homicide 1st & 2nd Degree | I | violent |
| `01B` | Involuntary Manslaughter | I | other |
| `02` | Criminal Sexual Assault | I | violent |
| `03` | Robbery | I | violent |
| `04A` | Aggravated Assault | I | violent |
| `04B` | Aggravated Battery | I | violent |
| `05` | Burglary | I | property |
| `06` | Larceny | I | property |
| `07` | Motor Vehicle Theft | I | property |
| `08A` | Simple Assault | II | other |
| `08B` | Simple Battery | II | other |
| `09` | Arson | I | property |
| `10` | Forgery & Counterfeiting | II | other |
| `11` | Fraud | II | other |
| `12` | Embezzlement | II | other |
| `13` | Stolen Property | II | other |
| `14` | Vandalism | II | other |
| `15` | Weapons Violation | II | other |
| `16` | Prostitution | II | other |
| `17` | Criminal Sexual Abuse | II | other |
| `18` | Drug Abuse | II | other |
| `19` | Gambling | II | other |
| `20` | Offenses Against Family | II | other |
| `22` | Liquor License | II | other |
| `24` | Disorderly Conduct | II | other |
| `26` | Misc Non-Index Offense | II | other |

Involuntary manslaughter (`01B`) is a Part I offence but is not counted as violent
crime, following UCR convention.

Without an FBI code, the category falls back to the **primary type**, but only for
types where that is unambiguous:

| Primary type | Category |
|---|---|
| HOMICIDE | violent |
| ROBBERY | violent |
| CRIMINAL SEXUAL ASSAULT | violent |
| CRIM SEXUAL ASSAULT | violent |
| BURGLARY | property |
| THEFT | property |
| MOTOR VEHICLE THEFT | property |
| ARSON | property |

ASSAULT and BATTERY are deliberately missing from this fallback. Simple assault and
battery are Part II ("other"), while aggravated assault and battery are Part I violent
crimes, and the primary type alone can't tell them apart. Without an FBI code they stay
`unclassified`, which is better than overcounting violent crime.

The build reports FBI codes it finds in the data that are not in the table above, and
how many combinations have no FBI code at all.

## Provenance

The FBI code list follows the codes used in the City of Chicago crimes dataset. It was
compiled without live access to the data portal. Before publishing analyses, compare it
with the portal's FBI code reference. Unknown codes are reported by the build, so a
mismatch surfaces rather than being silently miscategorised.
