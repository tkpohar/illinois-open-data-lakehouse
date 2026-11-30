"""Column profiling: a quick statistical picture of any table in the lakehouse.

``profile_table`` computes, in **one pass** over the table (or a sample of it):

- for every column: type, non-null and null counts, null share, distinct count;
- numbers: min, max, mean, standard deviation, 25th/50th/75th percentiles, zeros, negatives;
- dates and timestamps: min, max;
- text: min / max / mean length, empty strings;
- booleans: true / false counts;

and then the ``top`` most frequent values for each column (except JSON and list columns,
whose values are not useful to rank). Useful for writing expectations, spotting
surprises after an ingestion, or exploring a new source. See ``docs/profiling.md``.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from typing import Any

import duckdb

NUMERIC = re.compile(r"^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|"
                     r"UBIGINT|FLOAT|REAL|DOUBLE|DECIMAL.*)$")
TEMPORAL = re.compile(r"^(DATE|TIME|TIMESTAMP.*)$")


def category(sql_type: str) -> str:
    t = sql_type.upper()
    if NUMERIC.match(t):
        return "numeric"
    if TEMPORAL.match(t):
        return "temporal"
    if t == "BOOLEAN":
        return "boolean"
    if t == "VARCHAR":
        return "text"
    if t == "JSON":
        return "json"
    if t.endswith("[]") or t.startswith(("STRUCT", "MAP", "LIST")):
        return "nested"
    return "other"


@dataclass
class ColumnProfile:
    name: str
    type: str
    category: str
    count: int = 0  # non-null values
    nulls: int = 0
    null_share: float = 0.0
    distinct: int | None = None
    stats: dict[str, Any] = field(default_factory=dict)
    top: list[tuple[Any, int]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["top"] = [{"value": str(v), "count": n} for v, n in self.top]
        d["stats"] = {k: (v if isinstance(v, (int, float)) or v is None else str(v))
                      for k, v in self.stats.items()}
        return d


@dataclass
class TableProfile:
    table: str
    rows: int  # rows profiled (after sampling)
    total_rows: int
    sampled: bool
    columns: list[ColumnProfile] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"table": self.table, "rows": self.rows, "total_rows": self.total_rows,
                "sampled": self.sampled, "columns": [c.to_dict() for c in self.columns]}


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def resolve_table(con: duckdb.DuckDBPyConnection, name: str) -> str:
    """``schema.table`` for ``name`` (``silver.crimes`` or an unambiguous ``crimes``)."""
    if "." in name:
        schema, table = name.split(".", 1)
        rows = con.execute(
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE table_schema = ? AND table_name = ?", [schema, table]).fetchall()
    else:
        rows = con.execute(
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE table_name = ? AND table_schema NOT IN ('information_schema', 'pg_catalog')",
            [name]).fetchall()
    if not rows:
        raise ValueError(f"No table or view named {name!r}")
    if len(rows) > 1:
        options = ", ".join(f"{s}.{t}" for s, t in sorted(rows))
        raise ValueError(f"{name!r} is ambiguous: {options}")
    return f"{rows[0][0]}.{rows[0][1]}"


def _aggregates(col: str, cat: str) -> list[tuple[str, str]]:
    c = _q(col)
    aggs = [("count", f"count({c})"), ("distinct", f"count(DISTINCT {c})")]
    if cat in ("json", "nested"):
        aggs = [("count", f"count({c})")]
    if cat == "numeric":
        aggs += [("min", f"min({c})"), ("max", f"max({c})"),
                 ("mean", f"avg({c})"), ("std", f"stddev_samp({c})"),
                 ("p25", f"quantile_cont({c}, 0.25)"), ("p50", f"quantile_cont({c}, 0.5)"),
                 ("p75", f"quantile_cont({c}, 0.75)"),
                 ("zeros", f"count(*) FILTER (WHERE {c} = 0)"),
                 ("negatives", f"count(*) FILTER (WHERE {c} < 0)")]
    elif cat == "temporal":
        aggs += [("min", f"min({c})"), ("max", f"max({c})")]
    elif cat in ("text", "json"):
        aggs += [("min_length", f"min(length(CAST({c} AS VARCHAR)))"),
                 ("max_length", f"max(length(CAST({c} AS VARCHAR)))"),
                 ("mean_length", f"avg(length(CAST({c} AS VARCHAR)))")]
        if cat == "text":
            aggs.append(("empty", f"count(*) FILTER (WHERE {c} = '')"))
    elif cat == "boolean":
        aggs += [("true", f"count(*) FILTER (WHERE {c})"),
                 ("false", f"count(*) FILTER (WHERE NOT {c})")]
    return aggs


def profile_table(
    con: duckdb.DuckDBPyConnection,
    name: str,
    columns: Sequence[str] | None = None,
    top: int = 5,
    sample: int | None = None,
) -> TableProfile:
    table = resolve_table(con, name)
    schema, tbl = table.split(".", 1)
    described = con.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position", [schema, tbl]
    ).fetchall()
    if columns:
        known = {c for c, _ in described}
        unknown = [c for c in columns if c not in known]
        if unknown:
            raise ValueError(f"{table} has no column(s) {unknown}")
        described = [(c, t) for c, t in described if c in columns]

    source = f"{_q(schema)}.{_q(tbl)}"
    total = int(con.execute(f"SELECT count(*) FROM {source}").fetchone()[0])
    sampled = sample is not None and sample < total
    if sampled:
        con.execute(f"CREATE OR REPLACE TEMP TABLE _profile_sample AS SELECT * FROM {source} "
                    f"USING SAMPLE reservoir({int(sample)} ROWS) REPEATABLE (42)")
        source = "_profile_sample"
    rows = int(con.execute(f"SELECT count(*) FROM {source}").fetchone()[0])

    profiles = [ColumnProfile(c, t, category(t)) for c, t in described]
    selects, keys = [], []
    for i, p in enumerate(profiles):
        for key, expr in _aggregates(p.name, p.category):
            selects.append(f"{expr} AS a{i}_{len(keys)}")
            keys.append((i, key))
    values = con.execute(f"SELECT {', '.join(selects)} FROM {source}").fetchone() if selects \
        else ()
    for (i, key), value in zip(keys, values, strict=True):
        p = profiles[i]
        if key == "count":
            p.count = int(value)
        elif key == "distinct":
            p.distinct = int(value)
        else:
            if isinstance(value, float):
                value = round(value, 4)
            p.stats[key] = value
    for p in profiles:
        p.nulls = rows - p.count
        p.null_share = round(p.nulls / rows, 4) if rows else 0.0
        if top and p.category not in ("json", "nested") and p.count:
            c = _q(p.name)
            p.top = [(v, int(n)) for v, n in con.execute(
                f"SELECT {c}, count(*) AS n FROM {source} WHERE {c} IS NOT NULL "
                f"GROUP BY 1 ORDER BY n DESC, 1 LIMIT {int(top)}").fetchall()]
    if sampled:
        con.execute("DROP TABLE _profile_sample")
    return TableProfile(table, rows, total, sampled, profiles)


def _short(value: Any, width: int = 24) -> str:
    text = "∅" if value is None else str(value)
    return text if len(text) <= width else text[: width - 1] + "…"


def format_profile(p: TableProfile) -> str:
    head = f"{p.table}: {p.rows:,} rows"
    if p.sampled:
        head += f" (sample of {p.total_rows:,})"
    lines = [head, ""]
    header = f"{'column':<26} {'type':<12} {'nulls':>8} {'null%':>7} {'distinct':>9}  summary"
    lines += [header, "-" * len(header)]
    for c in p.columns:
        s = c.stats
        if not c.count:
            summary = "all null"
        elif c.category == "numeric":
            summary = (f"min {_short(s.get('min'), 12)}  p50 {_short(s.get('p50'), 12)}  "
                       f"max {_short(s.get('max'), 12)}  mean {_short(s.get('mean'), 12)}")
        elif c.category == "temporal":
            summary = f"{_short(s.get('min'), 26)} .. {_short(s.get('max'), 26)}"
        elif c.category == "boolean":
            summary = f"true {s.get('true')}  false {s.get('false')}"
        elif c.category in ("text", "json"):
            summary = f"length {s.get('min_length')}..{s.get('max_length')}"
        else:
            summary = ""
        if c.top and c.category in ("text", "boolean"):
            summary += "  top: " + ", ".join(f"{_short(v, 18)} ({n})" for v, n in c.top[:3])
        distinct = "" if c.distinct is None else f"{c.distinct:,}"
        lines.append(f"{_short(c.name, 26):<26} {_short(c.type, 12):<12} {c.nulls:>8,} "
                     f"{c.null_share:>7.1%} {distinct:>9}  {summary}")
    return "\n".join(lines)
