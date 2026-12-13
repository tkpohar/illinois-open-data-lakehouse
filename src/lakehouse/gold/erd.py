"""Generate the gold star-schema ERD (``docs/star-schema.md``, Mermaid) from code.

Nothing in the diagram is typed by hand:

* **Tables and columns** come from actually building the gold layer from the offline
  fixtures in a throwaway in-memory database (``information_schema``).
* **Relationships** are the gold ``references`` expectations in
  ``lakehouse.quality.gold_suites``, the same ones ``lakehouse dq --gold`` enforces, so
  the diagram cannot show a join the checks don't verify (or miss one they do).
* **Primary keys** are each table's grain: its ``unique`` expectation.

``check()`` compares the committed file with a fresh render, like the silver data
dictionary. Regenerate with ``lakehouse docs erd``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import duckdb

DEFAULT_PATH = Path(__file__).resolve().parents[3] / "docs" / "star-schema.md"

#: Doc pages describing each table (relative to docs/).
DOC_LINKS = {
    "gold.dim_date": "gold-dates.md",
    "gold.dim_time": "gold-dates.md",
    "gold.dim_location": "gold-locations.md",
    "gold.dim_community_area": "gold-locations.md",
    "gold.dim_police_district": "gold-locations.md",
    "gold.dim_ward": "gold-locations.md",
    "gold.dim_crime_type": "gold-crime-types.md",
    "gold.fact_crime_incidents": "gold-facts.md",
    "gold.fact_service_requests": "gold-facts.md",
    "gold.fact_taxi_trips": "gold-facts.md",
    "gold.agg_daily_crime_by_community_area": "gold-aggregates.md",
    "gold.agg_311_sla_by_department": "gold-aggregates.md",
}


@dataclass(frozen=True)
class Relationship:
    child: str  # fact, aggregate or snowflaked dimension (the "many" side)
    column: str  # foreign key column on the child
    parent: str  # dimension (the "one" side)
    parent_column: str


@dataclass
class Schema:
    columns: dict[str, list[tuple[str, str]]]  # table -> [(column, type)]
    grain: dict[str, tuple[str, ...]]  # table -> unique columns
    relationships: list[Relationship]

    def foreign_keys(self, table: str) -> set[str]:
        return {r.column for r in self.relationships if r.child == table}

    def kind(self, table: str) -> str:
        return table.split(".")[1].split("_")[0]  # dim / fact / agg


def relationships() -> list[Relationship]:
    """Gold-to-gold ``references`` expectations, in suite order."""
    from lakehouse.quality.gold_suites import GOLD_SUITES

    out = []
    for table, exps in GOLD_SUITES.items():
        for e in exps:
            if e.kind == "references" and e.ref_table.startswith("gold."):
                out.append(Relationship(table, e.column, e.ref_table, e.ref_column))
    return out


def grains() -> dict[str, tuple[str, ...]]:
    """Each gold table's grain: the columns of its (first) ``unique`` expectation."""
    from lakehouse.quality.gold_suites import GOLD_SUITES

    out = {}
    for table, exps in GOLD_SUITES.items():
        uniques = [e.columns for e in exps if e.kind == "unique"]
        if uniques:
            out[table] = tuple(uniques[0])
    return out


def build_schema() -> Schema:
    """Build silver and gold from the fixtures in memory and read the gold columns."""
    from lakehouse.fixtures import load_fixtures
    from lakehouse.gold.build import build_all
    from lakehouse.reference import load_all
    from lakehouse.silver.registry import REGISTRY
    from lakehouse.storage.bronze import BronzeStore

    store = BronzeStore(":memory:")
    try:
        load_fixtures(store)
        load_all(store)
        REGISTRY.run(store)
        built = build_all(store.con)
        if built.skipped:
            raise RuntimeError(f"gold build skipped steps: {built.skipped}")
        columns = _columns(store.con)
    finally:
        store.close()
    return Schema(columns, grains(), relationships())


def _columns(con: duckdb.DuckDBPyConnection) -> dict[str, list[tuple[str, str]]]:
    out: dict[str, list[tuple[str, str]]] = {}
    for table, column, dtype in con.execute(
        "SELECT table_schema || '.' || table_name, column_name, data_type "
        "FROM information_schema.columns WHERE table_schema = 'gold' "
        "ORDER BY table_name, ordinal_position"
    ).fetchall():
        out.setdefault(table, []).append((column, dtype))
    return out


def mermaid_type(dtype: str) -> str:
    """Mermaid attribute types must be single words: ``VARCHAR[]`` -> ``VARCHAR_LIST``,
    ``DECIMAL(9,2)`` -> ``DECIMAL``, ``TIMESTAMP WITH TIME ZONE`` -> ``TIMESTAMPTZ``."""
    dtype = dtype.upper().replace("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ")
    dtype = re.sub(r"\(.*?\)", "", dtype).replace("[]", "_LIST")
    return re.sub(r"\W+", "_", dtype).strip("_")


def _entity(table: str) -> str:
    return table.split(".", 1)[1]


def _attributes(schema: Schema, table: str, keys_only: bool) -> list[str]:
    fks, grain = schema.foreign_keys(table), set(schema.grain.get(table, ()))
    lines = []
    for column, dtype in schema.columns[table]:
        marks = [m for m, on in (("PK", column in grain), ("FK", column in fks)) if on]
        if keys_only and not marks:
            continue
        suffix = f" {', '.join(marks)}" if marks else ""
        lines.append(f"        {mermaid_type(dtype)} {column}{suffix}")
    return lines


def _diagram(schema: Schema, tables: list[str], full: set[str]) -> list[str]:
    lines = ["```mermaid", "erDiagram"]
    for table in tables:
        attrs = _attributes(schema, table, keys_only=table not in full)
        lines += [f"    {_entity(table)} {{", *attrs, "    }"]
    shown = set(tables)
    for r in schema.relationships:
        if r.child in shown and r.parent in shown:
            lines.append(f'    {_entity(r.parent)} ||--o{{ {_entity(r.child)} : "{r.column}"')
    lines.append("```")
    return lines


def render(schema: Schema | None = None) -> str:
    schema = schema or build_schema()
    order = {"dim": 0, "fact": 1, "agg": 2}
    tables = sorted(schema.columns, key=lambda t: (order[schema.kind(t)], t))
    out = [
        "# Gold star schema",
        "",
        "<!-- Generated by `lakehouse docs erd` from the gold build and the gold DQ "
        "suites. Do not edit by hand. -->",
        "",
        "Entity-relationship diagrams of the gold layer, in "
        "[Mermaid](https://mermaid.js.org/syntax/entityRelationshipDiagram.html) "
        "(rendered by GitHub).",
        "Every relationship shown is a foreign key that `lakehouse dq --gold` checks "
        "([gold quality](gold-quality.md)). `PK` marks a table's grain, `FK` a key into "
        "a dimension. Each dimension has an unknown member (key -1, or 0 for "
        "`dim_location`), so every fact row joins.",
        "",
        "## Overview",
        "",
        "Keys only. Facts and aggregates are built from silver; dimensions from silver "
        "and the reference seeds. `dim_location` is snowflaked to the community area, "
        "district and ward dimensions.",
        "",
        *_diagram(schema, tables, full=set()),
        "",
        "## Tables",
        "",
        "| Table | Kind | Grain | Columns | Docs |",
        "|---|---|---|---|---|",
    ]
    kinds = {"dim": "dimension", "fact": "fact", "agg": "aggregate"}
    for t in tables:
        grain = ", ".join(f"`{c}`" for c in schema.grain.get(t, ())) or "n/a"
        link = f"[{DOC_LINKS[t]}]({DOC_LINKS[t]})" if t in DOC_LINKS else ""
        out.append(f"| `{t}` | {kinds[schema.kind(t)]} | {grain} | "
                   f"{len(schema.columns[t])} | {link} |")
    for t in tables:
        if schema.kind(t) == "dim" and not any(r.child == t for r in schema.relationships):
            continue
        parents = [r.parent for r in schema.relationships if r.child == t]
        shown = [t, *dict.fromkeys(p for p in parents if p != t)]
        out += [
            "",
            f"## `{t}`",
            "",
            "All columns of the table, with the dimensions it joins (keys only)."
            if schema.kind(t) != "dim"
            else "A snowflaked dimension: all its columns, with the dimensions it joins.",
            "",
            *_diagram(schema, shown, full={t}),
        ]
    return "\n".join(out) + "\n"


def write(path: Path | str = DEFAULT_PATH) -> Path:
    path = Path(path)
    path.write_text(render())
    return path


def check(path: Path | str = DEFAULT_PATH) -> bool:
    """True when the file at ``path`` matches a fresh render."""
    path = Path(path)
    return path.exists() and path.read_text() == render()
