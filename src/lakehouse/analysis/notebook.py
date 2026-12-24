"""A minimal SQL notebook: Markdown and SQL cells, executed against DuckDB.

One definition, three outputs:

- :func:`execute` runs every SQL cell and keeps its columns and rows;
- :func:`to_markdown` renders the cells and their results as a Markdown report;
- :func:`to_ipynb` exports a Jupyter notebook (nbformat 4) whose SQL cells run the
  same queries with ``duckdb``. The committed notebooks are generated with it, and
  ``lakehouse analysis NAME --ipynb PATH --check`` fails when one is stale.

Cells may use ``{param}`` placeholders (Markdown cells too, for the text). Parameters
are integers, validated before they are substituted, so a notebook never interpolates
free text into SQL.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import duckdb

MAX_ROWS = 50  # rows shown per result in reports


@dataclass(frozen=True)
class Cell:
    kind: str  # "md" | "sql"
    text: str
    name: str | None = None  # SQL cells: the result's key

    def __post_init__(self) -> None:
        if self.kind not in ("md", "sql"):
            raise ValueError(f"cell kind must be 'md' or 'sql', not {self.kind!r}")
        if self.kind == "sql" and not self.name:
            raise ValueError("SQL cells need a name")


def md(text: str) -> Cell:
    return Cell("md", text.strip())


def sql(name: str, text: str) -> Cell:
    return Cell("sql", text.strip(), name)


@dataclass(frozen=True)
class Param:
    name: str
    default: int
    help: str
    minimum: int = 1


@dataclass(frozen=True)
class Notebook:
    name: str
    title: str
    cells: tuple[Cell, ...]
    params: tuple[Param, ...] = ()
    requires: tuple[str, ...] = ()  # tables that must exist

    def __post_init__(self) -> None:
        names = [c.name for c in self.cells if c.kind == "sql"]
        if len(names) != len(set(names)):
            raise ValueError(f"duplicate SQL cell names in {self.name}")

    def resolve(self, params: Mapping[str, Any] | None = None) -> dict[str, int]:
        """Defaults overridden by ``params``; unknown names and bad values raise."""
        given = dict(params or {})
        known = {p.name: p for p in self.params}
        unknown = sorted(set(given) - set(known))
        if unknown:
            raise ValueError(f"unknown parameter(s) for {self.name}: {', '.join(unknown)}")
        out = {}
        for p in self.params:
            value = given.get(p.name)
            value = p.default if value is None else value
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(f"{p.name} must be an integer, not {value!r}")
            if value < p.minimum:
                raise ValueError(f"{p.name} must be at least {p.minimum}, not {value}")
            out[p.name] = value
        return out

    def render(self, cell: Cell, params: Mapping[str, int]) -> str:
        return cell.text.format(**params)


@dataclass
class Result:
    name: str
    sql: str
    columns: list[str]
    rows: list[tuple]

    def as_dicts(self) -> list[dict[str, Any]]:
        return [dict(zip(self.columns, r, strict=True)) for r in self.rows]


@dataclass
class Execution:
    notebook: Notebook
    params: dict[str, int]
    results: dict[str, Result] = field(default_factory=dict)

    def __getitem__(self, name: str) -> Result:
        return self.results[name]


class MissingTableError(RuntimeError):
    """A table the notebook needs is not in the database (run the pipeline first)."""


def _table_exists(con: duckdb.DuckDBPyConnection, table: str) -> bool:
    schema, name = table.split(".")
    return bool(con.execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema = ? AND table_name = ?", [schema, name]).fetchone()[0])


def execute(nb: Notebook, con: duckdb.DuckDBPyConnection,
            params: Mapping[str, Any] | None = None) -> Execution:
    resolved = nb.resolve(params)
    missing = [t for t in nb.requires if not _table_exists(con, t)]
    if missing:
        raise MissingTableError(
            f"{nb.name} needs {', '.join(missing)}; build gold first (`lakehouse run`)")
    run = Execution(nb, resolved)
    for cell in nb.cells:
        if cell.kind != "sql":
            continue
        text = nb.render(cell, resolved)
        cur = con.execute(text)
        run.results[cell.name] = Result(cell.name, text, [d[0] for d in cur.description],
                                        cur.fetchall())
    return run


# --- rendering ---------------------------------------------------------------------


def format_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        return f"{value:,.2f}" if abs(value) >= 1000 else f"{value:.2f}".rstrip("0").rstrip(".")
    if isinstance(value, Decimal):
        return format_value(float(value))
    if isinstance(value, int) and not isinstance(value, bool):
        return f"{value:,}" if abs(value) >= 10000 else str(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value).replace("|", "\\|").replace("\n", " ")


def markdown_table(result: Result, max_rows: int = MAX_ROWS) -> str:
    if not result.rows:
        return "_No rows._"
    lines = ["| " + " | ".join(result.columns) + " |",
             "|" + "---|" * len(result.columns)]
    for row in result.rows[:max_rows]:
        lines.append("| " + " | ".join(format_value(v) for v in row) + " |")
    if len(result.rows) > max_rows:
        lines.append(f"\n_{len(result.rows) - max_rows} more rows not shown._")
    return "\n".join(lines)


def to_markdown(run: Execution, show_sql: bool = True, max_rows: int = MAX_ROWS) -> str:
    nb = run.notebook
    params = ", ".join(f"`{k}={v}`" for k, v in run.params.items())
    out = [f"# {nb.title}", ""]
    if params:
        out += [f"Parameters: {params}", ""]
    for cell in nb.cells:
        if cell.kind == "md":
            out += [nb.render(cell, run.params), ""]
            continue
        result = run.results[cell.name]
        if show_sql:
            out += ["```sql", result.sql, "```", ""]
        out += [markdown_table(result, max_rows), ""]
    return "\n".join(out).rstrip() + "\n"


def _source(text: str) -> list[str]:
    lines = text.split("\n")
    return [line + "\n" for line in lines[:-1]] + [lines[-1]]


def to_ipynb(nb: Notebook, db_hint: str = "data/lakehouse.duckdb") -> str:
    """The notebook as Jupyter JSON (nbformat 4.5), without outputs.

    The first code cell opens the database read-only and sets the parameters; each SQL
    cell becomes ``con.sql(...)``, which DuckDB renders as a table in Jupyter."""
    params = nb.resolve()
    setup = ["import duckdb", "", f"DB = {db_hint!r}  # built by `lakehouse run`",
             "con = duckdb.connect(DB, read_only=True)", ""]
    setup += [f"{k} = {v}  # {p.help}" for p, (k, v) in zip(nb.params, params.items(),
                                                            strict=True)]
    cells: list[dict[str, Any]] = [{
        "cell_type": "markdown", "id": "title", "metadata": {},
        "source": _source(f"# {nb.title}\n\nGenerated from `lakehouse.analysis."
                          f"{nb.name.replace('-', '_')}`; regenerate with "
                          f"`lakehouse analysis {nb.name} --ipynb PATH`.")}]
    cells.append({"cell_type": "code", "id": "setup", "metadata": {},
                  "execution_count": None, "outputs": [],
                  "source": _source("\n".join(setup))})
    for i, cell in enumerate(nb.cells):
        if cell.kind == "md":
            cells.append({"cell_type": "markdown", "id": f"md-{i}", "metadata": {},
                          "source": _source(nb.render(cell, params))})
            continue
        # an f-string when the cell uses parameters, so the setup cell's values apply
        used = [p.name for p in nb.params if "{" + p.name + "}" in cell.text]
        if used:
            body = cell.text.replace("{", "{{").replace("}", "}}")
            for name in used:
                body = body.replace("{{" + name + "}}", "{" + name + "}")
        else:
            body = cell.text.format()  # no placeholders: only undo escaped braces
        prefix = "f" if used else ""
        code = f'{cell.name} = con.sql({prefix}"""\n{body}\n""")\n{cell.name}'
        cells.append({"cell_type": "code", "id": cell.name.replace("_", "-"), "metadata": {},
                      "execution_count": None, "outputs": [], "source": _source(code)})
    doc = {
        "cells": cells,
        "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python",
                                    "name": "python3"},
                     "language_info": {"name": "python"}},
        "nbformat": 4, "nbformat_minor": 5,
    }
    return json.dumps(doc, indent=1, ensure_ascii=False) + "\n"


def run_ipynb_cells(source: str, namespace: dict[str, Any]) -> dict[str, Any]:
    """Execute an exported notebook's code cells in ``namespace`` (used by the tests
    to prove the export runs; needs no Jupyter)."""
    doc = json.loads(source)
    for cell in doc["cells"]:
        if cell["cell_type"] == "code":
            exec("".join(cell["source"]), namespace)  # noqa: S102 - our own generated code
    return namespace


def params_from_args(nb: Notebook, values: Mapping[str, Any]) -> dict[str, Any]:
    return {p.name: values.get(p.name) for p in nb.params if values.get(p.name) is not None}


__all__: Sequence[str] = (
    "Cell", "Execution", "MissingTableError", "Notebook", "Param", "Result", "execute",
    "markdown_table", "md", "sql", "to_ipynb", "to_markdown",
)
