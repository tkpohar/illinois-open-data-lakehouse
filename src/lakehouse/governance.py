"""Data governance: what is personal or sensitive, what is kept, and for how long.

Three parts, all documented in ``docs/governance.md``:

* **Classification.** Every column of every table (from :mod:`lakehouse.catalog`) and
  every field each source API publishes has one sensitivity class (``CLASSES``). A
  column whose name looks like it could hold personal data must be classified
  explicitly, so a new one cannot slip through as ``public`` by default.
* **Minimisation.** Fields that describe a person (``personal``), and any field listed
  in ``EXCLUDED_FIELDS``, are dropped by :meth:`BronzeStore.write` before a record is
  stored: they are never written. :func:`minimise` removes them from payloads stored
  before the policy existed.
* **Retention.** Every table has a rule (``retention_rules``). :func:`plan` says what is
  due to be deleted on a date and :func:`apply` deletes it in one transaction. Bronze
  keeps the latest version of every record; superseded versions and run logs expire.

Plus a content scan (:func:`scan`) that looks for e-mail addresses, phone numbers and
social security numbers in text columns and reports where, never the values, and
:func:`forget`, which deletes every stored version of given records for a takedown.
CLI: ``lakehouse governance review|scan|retention|forget``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

DEFAULT_PATH = Path(__file__).resolve().parents[2] / "docs" / "governance.md"

#: Sensitivity classes, least to most sensitive.
CLASSES = ("public", "operational", "identifier", "location", "personal")
CLASS_NOTES = {
    "public": "Describes an event, place or thing, not a person; safe to publish.",
    "operational": "Pipeline bookkeeping (runs, timestamps, statuses); internal.",
    "identifier": "Links a row to one real event, request, trip or vehicle; "
                  "pseudonymous, but joins to other data.",
    "location": "A precise place (block, address, coordinates, census tract); can help "
                "re-identify a person together with a time.",
    "personal": "Describes a person (age, sex, race, home); never stored.",
}

# --- columns of lakehouse tables --------------------------------------------------------

IDENTIFIER_COLUMNS = {"crime_id", "case_number", "sr_number", "parent_sr_number",
                      "trip_id", "taxi_id", "record_key"}
LOCATION_COLUMNS = {
    "block", "street_address", "zip_code", "latitude", "longitude", "x_coordinate",
    "y_coordinate", "latitude_clean", "longitude_clean", "pickup_census_tract",
    "dropoff_census_tract", "pickup_latitude", "pickup_longitude", "dropoff_latitude",
    "dropoff_longitude", "pickup_latitude_clean", "pickup_longitude_clean",
    "dropoff_latitude_clean", "dropoff_longitude_clean"}
OPERATIONAL_COLUMNS = {"run_id", "ingested_at", "ingest_seq", "silver_built_at",
                       "geo_status", "pickup_geo_status", "dropoff_geo_status"}
#: Names that look risky (``RISKY``) but were reviewed and hold nothing about a person.
REVIEWED_PUBLIC = {
    "name", "community_area_name", "district_name", "ward_name", "month_name",
    "day_name", "holiday_name", "location_description", "location_key",
    "pickup_location_key", "dropoff_location_key", "sr_short_code", "fbi_code"}
#: A column whose name matches this must be classified explicitly.
RISKY = re.compile(r"address|lat|lon|coord|tract|zip|block|_id$|number|name|age|sex|race"
                   r"|home|birth|phone|email|person|driver|arrestee|location|code$")

# --- fields of the source APIs (bronze payloads) ----------------------------------------

_SYSTEM = {":id": "identifier", ":created_at": "operational", ":updated_at": "operational"}
_COMPUTED_REGION = ":@computed_region_"  # Socrata's region codes for a point

SOURCE_FIELDS: dict[str, dict[str, str]] = {
    "chicago_crimes": {
        **dict.fromkeys(["id", "case_number"], "identifier"),
        **dict.fromkeys(["block", "x_coordinate", "y_coordinate", "latitude", "longitude",
                         "location"], "location"),
        **dict.fromkeys(["date", "iucr", "primary_type", "description",
                         "location_description", "arrest", "domestic", "beat", "district",
                         "ward", "community_area", "fbi_code", "year", "updated_on"],
                        "public"),
    },
    "chicago_311_requests": {
        **dict.fromkeys(["sr_number", "legacy_sr_number", "parent_sr_number"], "identifier"),
        **dict.fromkeys(["street_address", "street_number", "street_direction",
                         "street_name", "street_type", "zip_code", "x_coordinate",
                         "y_coordinate", "latitude", "longitude", "location"], "location"),
        **dict.fromkeys(["sr_type", "sr_short_code", "created_department",
                         "owner_department", "status", "origin", "created_date",
                         "last_modified_date", "closed_date", "city", "state", "duplicate",
                         "legacy_record", "community_area", "ward", "electrical_district",
                         "electricity_grid", "police_sector", "police_district",
                         "police_beat", "precinct", "sanitation_division_days",
                         "created_hour", "created_day_of_week", "created_month"], "public"),
    },
    "chicago_taxi_trips": {
        **dict.fromkeys(["trip_id", "taxi_id"], "identifier"),
        **dict.fromkeys(["pickup_census_tract", "dropoff_census_tract",
                         "pickup_centroid_latitude", "pickup_centroid_longitude",
                         "pickup_centroid_location", "dropoff_centroid_latitude",
                         "dropoff_centroid_longitude", "dropoff_centroid_location"],
                        "location"),
        **dict.fromkeys(["trip_start_timestamp", "trip_end_timestamp", "trip_seconds",
                         "trip_miles", "pickup_community_area", "dropoff_community_area",
                         "fare", "tips", "tolls", "extras", "trip_total", "payment_type",
                         "company"], "public"),
    },
    "illinois_urbana_arrests": {
        "incident_number": "identifier",
        "mapped_address": "location",
        **dict.fromkeys(["age_at_arrest", "arrestee_sex", "arrestee_race",
                         "arrestee_employment", "arrestee_residency_description",
                         "arrestee_home_city", "arrestee_home_state", "arrestee_home_zip"],
                        "personal"),
        **dict.fromkeys(["arrest_code", "date_of_arrest", "year_of_arrest",
                         "month_of_arrest", "arrest_type_description", "crime_code",
                         "crime_code_description", "crime_category_code",
                         "crime_category_description", "conspiracy_code", "statute",
                         "violation", "disposition_code", "disposition_description",
                         "arrest_resolution"], "public"),
    },
}

#: Fields dropped before storage although not ``personal``, with the reason.
EXCLUDED_FIELDS: dict[str, dict[str, str]] = {
    "illinois_urbana_arrests": {
        "mapped_address": "Where a person was arrested; with the date it can identify "
                          "them, and no table uses it.",
    },
}


def field_class(source: str, name: str) -> str | None:
    """The class of a source field, or None when it has not been reviewed."""
    if name.startswith(_COMPUTED_REGION):
        return "location"
    return SOURCE_FIELDS.get(source, {}).get(name) or _SYSTEM.get(name)


def excluded_fields(source: str) -> frozenset[str]:
    """Fields of ``source`` that are never stored: personal ones and ``EXCLUDED_FIELDS``."""
    personal = {f for f, c in SOURCE_FIELDS.get(source, {}).items() if c == "personal"}
    return frozenset(personal | set(EXCLUDED_FIELDS.get(source, {})))


def _rank(cls: str) -> int:
    return CLASSES.index(cls)


def payload_class(source: str) -> str:
    """The most sensitive class among the fields of ``source`` that are stored."""
    stored = [c for f, c in SOURCE_FIELDS[source].items()
              if f not in excluded_fields(source)] + list(_SYSTEM.values())
    return max(stored, key=_rank)


def _source_of(table: str) -> str | None:
    schema, name = table.split(".")
    base = name.removesuffix("__latest")
    return base if schema == "bronze" and base in SOURCE_FIELDS else None


def _operational_table(table: str) -> bool:
    schema, name = table.split(".")
    return schema in ("ops", "quality") or name.startswith("_")


def classify(table: str, column: str) -> str:
    """The sensitivity class of a column of a lakehouse table."""
    if _operational_table(table):
        return "operational"
    source = _source_of(table)
    if source and column == "payload":
        return payload_class(source)
    if column in IDENTIFIER_COLUMNS:
        return "identifier"
    if column in LOCATION_COLUMNS:
        return "location"
    if column in OPERATIONAL_COLUMNS:
        return "operational"
    return "public"


def unreviewed_columns(entries: list[Any]) -> list[str]:
    """Columns whose name looks risky but that no list classifies explicitly."""
    named = IDENTIFIER_COLUMNS | LOCATION_COLUMNS | OPERATIONAL_COLUMNS | REVIEWED_PUBLIC
    return sorted({f"{e.name}.{c.name}" for e in entries for c in e.columns
                   if not _operational_table(e.name) and not (_source_of(e.name)
                                                             and c.name == "payload")
                   and RISKY.search(c.name) and c.name not in named})


def stale_names(entries: list[Any]) -> list[str]:
    """Names in the column lists that no table has any more."""
    columns = {c.name for e in entries if not _operational_table(e.name) for c in e.columns}
    named = IDENTIFIER_COLUMNS | LOCATION_COLUMNS | OPERATIONAL_COLUMNS | REVIEWED_PUBLIC
    return sorted(named - columns)


# --- minimisation -----------------------------------------------------------------------


def strip(source: str, record: dict[str, Any]) -> dict[str, Any]:
    """``record`` without the fields of ``source`` that are never stored."""
    drop = excluded_fields(source)
    if not drop or not drop.intersection(record):
        return record
    return {k: v for k, v in record.items() if k not in drop}


def _tables(con: duckdb.DuckDBPyConnection, schema: str) -> set[str]:
    return {r[0] for r in con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = ? "
        "AND table_type = 'BASE TABLE'", [schema]).fetchall()}


def _quote(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _has_any(fields: frozenset[str]) -> str:
    return " OR ".join(f"json_exists(payload, {_quote(chr(36) + '.' + _json_key(f))})"
                       for f in sorted(fields))


def _json_key(name: str) -> str:
    return '"' + name.replace('"', '\\"') + '"'


def minimise(con: duckdb.DuckDBPyConnection, apply: bool = False) -> dict[str, int]:
    """Stored bronze rows that still hold a field that is never stored, per source; with
    ``apply`` the fields are removed from them (the caller commits)."""
    out = {}
    present = _tables(con, "bronze")
    for source in SOURCE_FIELDS:
        drop = excluded_fields(source)
        if not drop or source not in present:
            continue
        where = _has_any(drop)
        n = con.execute(f"SELECT count(*) FROM bronze.{source} WHERE {where}").fetchone()[0]
        if n and apply:
            patch = "{" + ", ".join(f"{_json_key(f)}: null" for f in sorted(drop)) + "}"
            con.execute(f"UPDATE bronze.{source} SET payload = "
                        f"json_merge_patch(payload, {_quote(patch)}) WHERE {where}")
        out[source] = int(n)
    return out


# --- retention --------------------------------------------------------------------------

BRONZE_SUPERSEDED_DAYS = 365
LOG_DAYS = 400  # 13 months: a full year to compare with, plus the current month


@dataclass(frozen=True)
class Rule:
    kind: str  # superseded, age, with_parent, forever, rebuilt, view
    keep: str  # what is kept, in words
    reason: str
    days: int | None = None
    column: str | None = None  # the time column an age rule reads
    parent: str | None = None  # with_parent: rows go with their parent's rows
    key: str | None = None  # with_parent: the column that links them


def retention_rules(entries: list[Any]) -> dict[str, Rule]:
    """The retention rule of every catalogued table."""
    fixed = {
        "bronze._ingestion_log": Rule(
            "forever", "Forever", "The incremental watermark is read from it; one row "
            "per ingestion run."),
        "bronze._schema_snapshots": Rule(
            "forever", "Forever", "Schema history of each source; one row per run."),
        "bronze._schema_drift": Rule(
            "forever", "Forever", "Record of how each source's schema changed."),
        "bronze._sources": Rule("forever", "Forever", "One row per source."),
        "reference._seed_log": Rule("forever", "Forever", "One row per seed load."),
        "silver._watermarks": Rule("forever", "Forever", "One row per silver table."),
        "silver._build_log": Rule(
            "age", f"{LOG_DAYS} days", "Build statistics are only needed for recent "
            "troubleshooting and trends.", LOG_DAYS, "built_at"),
        "ops.pipeline_runs": Rule(
            "age", f"{LOG_DAYS} days", "Run history for the status page and the success "
            "rate KPI, with a year to compare with.", LOG_DAYS, "started_at"),
        "ops.pipeline_step_runs": Rule(
            "with_parent", "As long as its run", "Steps belong to a run.",
            parent="ops.pipeline_runs", key="run_id"),
        "quality.check_runs": Rule(
            "age", f"{LOG_DAYS} days", "Check history for trends and the pass-rate KPI, "
            "with a year to compare with.", LOG_DAYS, "started_at"),
        "quality.results": Rule(
            "with_parent", "As long as its check run", "Results belong to a check run.",
            parent="quality.check_runs", key="check_run_id"),
    }
    rules = {}
    for e in entries:
        if e.name in fixed:
            rules[e.name] = fixed[e.name]
        elif e.kind == "view":
            rules[e.name] = Rule("view", "Nothing stored", "A view over its table.")
        elif _source_of(e.name):
            rules[e.name] = Rule(
                "superseded", f"Latest version forever; older versions "
                f"{BRONZE_SUPERSEDED_DAYS} days",
                "The latest version is the record; a superseded version is only kept to "
                "investigate a change for a year.", BRONZE_SUPERSEDED_DAYS, "ingested_at")
        elif e.layer == "reference":
            rules[e.name] = Rule(
                "forever", "Forever", "Small lookup data from seed files; history tables "
                "are the audit trail of changes.")
        elif e.layer in ("silver", "gold"):
            rules[e.name] = Rule(
                "rebuilt", "Follows its inputs", "Rebuilt from bronze, reference data or "
                "code; holds nothing that its inputs do not.")
    missing = sorted({e.name for e in entries} - set(rules))
    if missing:
        raise ValueError("no retention rule for " + ", ".join(missing))
    return rules


@dataclass
class Action:
    table: str
    kind: str
    rows: int
    cutoff: datetime | None = None


def _superseded(con: duckdb.DuckDBPyConnection, source: str, cutoff: datetime) -> str:
    from lakehouse.storage.bronze import latest_order_by

    return (f"SELECT rowid FROM (SELECT rowid, ingested_at, row_number() OVER ("
            f"PARTITION BY record_key ORDER BY {latest_order_by(con, source)}) AS version "
            f"FROM bronze.{source}) WHERE version > 1 "
            f"AND ingested_at < TIMESTAMP '{cutoff.isoformat(sep=' ')}'")


def _exists(con: duckdb.DuckDBPyConnection, table: str) -> bool:
    schema, name = table.split(".")
    return name in _tables(con, schema)


def plan(con: duckdb.DuckDBPyConnection, as_of: datetime,
         rules: dict[str, Rule] | None = None) -> list[Action]:
    """Rows each rule would delete on ``as_of`` (children before their parents)."""
    if rules is None:
        from lakehouse.catalog import collect

        rules = retention_rules(collect())
    actions = []
    for table, rule in rules.items():
        if rule.kind not in ("superseded", "age", "with_parent") or not _exists(con, table):
            continue
        actions.append(Action(table, rule.kind, int(con.execute(
            f"SELECT count(*) FROM {table} WHERE {_where(con, table, rule, rules, as_of)}"
        ).fetchone()[0]), _cutoff(rule, rules, as_of)))
    order = {"with_parent": 0, "superseded": 1, "age": 2}
    return sorted(actions, key=lambda a: (order[a.kind], a.table))


def _cutoff(rule: Rule, rules: dict[str, Rule], as_of: datetime) -> datetime:
    days = rule.days if rule.kind != "with_parent" else rules[rule.parent].days
    return as_of - timedelta(days=days)


def _where(con: duckdb.DuckDBPyConnection, table: str, rule: Rule,
           rules: dict[str, Rule], as_of: datetime) -> str:
    cutoff = _cutoff(rule, rules, as_of)
    stamp = f"TIMESTAMP '{cutoff.isoformat(sep=' ')}'"
    if rule.kind == "age":
        return f"{rule.column} < {stamp}"
    if rule.kind == "with_parent":
        parent = rules[rule.parent]
        return (f"{rule.key} IN (SELECT {rule.key} FROM {rule.parent} "
                f"WHERE {parent.column} < {stamp})")
    return f"rowid IN ({_superseded(con, _source_of(table), cutoff)})"


def apply(con: duckdb.DuckDBPyConnection, as_of: datetime,
          rules: dict[str, Rule] | None = None) -> list[Action]:
    """Delete everything :func:`plan` finds and remove never-stored fields from bronze
    payloads, in one transaction. Returns the plan that was carried out."""
    if rules is None:
        from lakehouse.catalog import collect

        rules = retention_rules(collect())
    actions = plan(con, as_of, rules)
    con.execute("BEGIN TRANSACTION")
    try:
        for a in actions:
            if a.rows:
                con.execute(f"DELETE FROM {a.table} WHERE "
                            f"{_where(con, a.table, rules[a.table], rules, as_of)}")
        minimise(con, apply=True)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return actions


def forget(con: duckdb.DuckDBPyConnection, source: str, keys: list[str],
           apply: bool = False) -> int:
    """Stored versions of the given records of ``source``; with ``apply`` they are
    deleted. Silver and gold keep them until ``lakehouse silver --full-refresh`` and
    ``lakehouse gold all`` rebuild them from bronze."""
    if source not in _tables(con, "bronze"):
        return 0
    marks = ", ".join("?" for _ in keys)
    n = int(con.execute(f"SELECT count(*) FROM bronze.{source} WHERE record_key IN ({marks})",
                        keys).fetchone()[0])
    if n and apply:
        con.execute(f"DELETE FROM bronze.{source} WHERE record_key IN ({marks})", keys)
    return n


# --- review of a live database ----------------------------------------------------------


def unreviewed_fields(con: duckdb.DuckDBPyConnection) -> dict[str, list[str]]:
    """Fields in the latest schema snapshot of each source that have no class yet."""
    if "_schema_snapshots" not in _tables(con, "bronze"):
        return {}
    rows = con.execute(
        "SELECT source, schema FROM bronze._schema_snapshots "
        "QUALIFY row_number() OVER (PARTITION BY source ORDER BY captured_at DESC) = 1"
    ).fetchall()
    import json

    out = {}
    for source, schema in rows:
        fields = sorted(f for f in json.loads(schema) if field_class(source, f) is None)
        if fields:
            out[source] = fields
    return out


# --- content scan -----------------------------------------------------------------------

PATTERNS = {
    "email": r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}",
    "phone": r"(^|[^0-9])\(?[2-9][0-9]{2}\)?[-. ][0-9]{3}[-. ][0-9]{4}([^0-9]|$)",
    "ssn": r"(^|[^0-9])[0-9]{3}-[0-9]{2}-[0-9]{4}([^0-9]|$)",
}


@dataclass
class Finding:
    table: str
    column: str
    pattern: str
    rows: int
    keys: list[str] = field(default_factory=list)  # a few record keys, never values


def scan(con: duckdb.DuckDBPyConnection, samples: int = 3) -> list[Finding]:
    """Rows whose text matches a personal-data pattern, in every text column of the data
    layers (bronze payloads included)."""
    columns = con.execute(
        "SELECT table_schema || '.' || table_name, column_name, data_type "
        "FROM information_schema.columns c JOIN information_schema.tables t "
        "USING (table_schema, table_name) WHERE t.table_type = 'BASE TABLE' "
        "AND table_schema IN ('bronze', 'reference', 'silver', 'gold') "
        "AND table_name NOT LIKE '\\_%' ESCAPE '\\' "
        "AND data_type IN ('VARCHAR', 'JSON') ORDER BY 1, 2").fetchall()
    keyed = {t for t, c, _ in columns if c == "record_key"}
    findings = []
    for table, column, _ in columns:
        key = "record_key" if table in keyed else "CAST(rowid AS VARCHAR)"
        for name, regex in PATTERNS.items():
            rows = con.execute(
                f'SELECT {key} FROM {table} WHERE regexp_matches(CAST("{column}" AS VARCHAR)'
                f", {_quote(regex)}) ORDER BY 1").fetchall()
            if rows:
                findings.append(Finding(table, column, name, len(rows),
                                        [str(r[0]) for r in rows[:samples]]))
    return findings


# --- docs/governance.md -----------------------------------------------------------------

_BLOCK = re.compile(r"(<!-- generated:(\w+) -->\n).*?(<!-- /generated -->)", re.S)


def _classes_table() -> str:
    rows = ["| Class | Meaning |", "|---|---|"]
    rows += [f"| `{c}` | {CLASS_NOTES[c]} |" for c in CLASSES]
    return "\n".join(rows)


def _names(names: list[str]) -> str:
    return ", ".join(f"`{n}`" for n in names) or "—"


def _columns_table(entries: list[Any]) -> str:
    rows = ["| Table | Identifier | Location | Public | Operational |", "|---|---|---|---|---|"]
    for e in entries:
        if _operational_table(e.name) or e.kind == "view":
            continue
        by: dict[str, list[str]] = {c: [] for c in CLASSES}
        for c in e.columns:
            by[classify(e.name, c.name)].append(c.name)
        if by["personal"]:
            raise ValueError(f"{e.name} stores personal columns: {by['personal']}")
        rows.append(f"| `{e.name}` | {_names(by['identifier'])} | "
                    f"{_names(by['location'])} | {len(by['public']) or '—'} | "
                    f"{len(by['operational']) or '—'} |")
    return "\n".join(rows)


def _sources_table() -> str:
    rows = ["| Source | Identifier | Location | Personal (never stored) | Public |",
            "|---|---|---|---|---|"]
    for source, fields in SOURCE_FIELDS.items():
        def cell(cls: str, fields: dict[str, str] = fields, source: str = source) -> str:
            names = [f for f, c in fields.items() if c == cls]
            if cls == "public":
                return str(len(names))
            drop = excluded_fields(source)
            return ", ".join(f"`{n}`" + (" (not stored)" if n in drop and cls != "personal"
                                         else "") for n in names) or "—"
        rows.append(f"| `{source}` | {cell('identifier')} | {cell('location')} | "
                    f"{cell('personal')} | {cell('public')} |")
    return "\n".join(rows)


def _retention_table(entries: list[Any]) -> str:
    rules = retention_rules(entries)
    rows = ["| Table | Kept | Why | Enforced by |", "|---|---|---|---|"]
    for e in entries:
        rule = rules[e.name]
        how = {"superseded": "`lakehouse governance retention --apply`",
               "age": "`lakehouse governance retention --apply`",
               "with_parent": "`lakehouse governance retention --apply`",
               "rebuilt": "`lakehouse silver --full-refresh`" if e.layer == "silver"
               else "`lakehouse gold all`"}.get(rule.kind, "—")
        rows.append(f"| `{e.name}` | {rule.keep} | {rule.reason} | {how} |")
    return "\n".join(rows)


def render(text: str | None = None) -> str:
    """``docs/governance.md`` with its generated tables brought up to date."""
    from lakehouse.catalog import collect

    text = DEFAULT_PATH.read_text() if text is None else text
    entries = collect()
    tables = {"classes": _classes_table, "columns": lambda: _columns_table(entries),
              "sources": _sources_table, "retention": lambda: _retention_table(entries)}
    seen = []

    def block(match: re.Match) -> str:
        name = match.group(2)
        if name not in tables:
            raise ValueError(f"docs/governance.md: unknown generated block {name!r}")
        seen.append(name)
        return match.group(1) + tables[name]() + "\n" + match.group(3)

    text = _BLOCK.sub(block, text)
    missing = sorted(set(tables) - set(seen))
    if missing:
        raise ValueError(f"docs/governance.md has no generated block for {missing}")
    return text


def write(path: Path | str = DEFAULT_PATH) -> Path:
    path = Path(path)
    path.write_text(render(path.read_text()))
    return path


def check(path: Path | str = DEFAULT_PATH) -> bool:
    path = Path(path)
    return path.exists() and path.read_text() == render(path.read_text())
