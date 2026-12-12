"""Declarative data-quality expectations, compiled to SQL and run in DuckDB.

Four expectation types cover the basics:

==================  ==========================================================
``NotNull``         the column has no NULLs
``Unique``          no two rows share the same (non-NULL) value(s)
``InRange``         values lie within ``[min, max]`` (either bound optional)
``AcceptedValues``  values are in a fixed set
``References``      values exist in another table's key column (referential
                    integrity); skipped when the reference table is missing
``Reconciles``      a table-level aggregate (e.g. ``count(*)``, ``sum(x)``) equals
                    the same figure computed on another table, or a constant;
                    skipped when the other table is missing
==================  ==========================================================

``Unique``, ``InRange`` and ``AcceptedValues`` ignore NULLs (that is ``NotNull``'s job).
Every expectation counts its **failing rows**, keeps a small sample of offending values,
and passes when the failing share is at most ``1 - mostly`` (``mostly=1.0``, the default,
means "no failures"; ``mostly=0.99`` tolerates 1 %).

``severity`` says what a failure means: ``error`` (default) should stop a pipeline,
``warn`` is reported but does not. See ``docs/data-quality.md`` and ``docs/severity.md``.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import duckdb

SAMPLE_SIZE = 5
SEVERITIES = ("warn", "error")


@dataclass
class ExpectationResult:
    name: str
    table: str
    kind: str
    columns: tuple[str, ...]
    passed: bool
    failing_rows: int
    total_rows: int
    mostly: float = 1.0
    sample: list[Any] = field(default_factory=list)
    error: str | None = None  # SQL error (e.g. missing column): counts as a failure
    severity: str = "error"
    skipped: bool = False  # the check could not apply (e.g. reference table missing)
    note: str | None = None

    @property
    def status(self) -> str:
        """``pass``/``skipped``, or ``warn``/``fail`` for a failure depending on severity."""
        if self.skipped:
            return "skipped"
        if self.passed:
            return "pass"
        return "warn" if self.severity == "warn" else "fail"

    @property
    def failing_share(self) -> float:
        return self.failing_rows / self.total_rows if self.total_rows else 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "table": self.table,
            "kind": self.kind,
            "columns": list(self.columns),
            "passed": self.passed,
            "failing_rows": self.failing_rows,
            "total_rows": self.total_rows,
            "failing_share": round(self.failing_share, 6),
            "mostly": self.mostly,
            "sample": [str(v) for v in self.sample],
            "error": self.error,
            "severity": self.severity,
            "status": self.status,
            "skipped": self.skipped,
            "note": self.note,
        }


@dataclass(frozen=True)
class Expectation:
    """Base class. Subclasses define ``kind``, ``columns`` and ``_failing_sql``."""

    table: str
    mostly: float = 1.0
    name: str | None = None
    description: str = ""
    severity: str = "error"

    kind = "expectation"

    def __post_init__(self) -> None:
        if not 0.0 <= self.mostly <= 1.0:
            raise ValueError(f"mostly must be within [0, 1], got {self.mostly}")
        if self.severity not in SEVERITIES:
            raise ValueError(f"severity must be one of {SEVERITIES}, got {self.severity!r}")

    @property
    def columns(self) -> tuple[str, ...]:  # pragma: no cover - overridden
        raise NotImplementedError

    @property
    def label(self) -> str:
        return self.name or f"{self.kind}:{'+'.join(self.columns)}"

    def _failing_sql(self) -> tuple[str, list[Any]]:  # pragma: no cover - overridden
        """A WHERE condition selecting failing rows, and its parameters."""
        raise NotImplementedError

    def _sample_sql(self, condition: str) -> str:
        cols = ", ".join(self.columns)
        return (
            f"SELECT DISTINCT {cols} FROM {self.table} WHERE {condition} "
            f"ORDER BY {cols} LIMIT {SAMPLE_SIZE}"
        )

    def run(self, con: duckdb.DuckDBPyConnection) -> ExpectationResult:
        result = ExpectationResult(
            self.label, self.table, self.kind, self.columns, False, 0, 0, self.mostly,
            severity=self.severity,
        )
        try:
            condition, params = self._failing_sql()
            total, failing = con.execute(
                f"SELECT count(*), count(*) FILTER (WHERE {condition}) FROM {self.table}",
                params,
            ).fetchone()
            sample_rows = con.execute(self._sample_sql(condition), params).fetchall()
        except duckdb.Error as exc:
            result.error = f"{type(exc).__name__}: {exc}".splitlines()[0]
            return result
        result.total_rows, result.failing_rows = int(total), int(failing)
        result.sample = [r[0] if len(r) == 1 else tuple(r) for r in sample_rows]
        result.passed = result.failing_share <= (1.0 - self.mostly) + 1e-12
        return result


@dataclass(frozen=True)
class NotNull(Expectation):
    column: str = ""
    kind = "not_null"

    @property
    def columns(self) -> tuple[str, ...]:
        return (self.column,)

    def _failing_sql(self) -> tuple[str, list[Any]]:
        return f"{self.column} IS NULL", []

    def _sample_sql(self, condition: str) -> str:
        return "SELECT 1 WHERE FALSE"  # the failing value is always NULL: nothing to show


@dataclass(frozen=True)
class Unique(Expectation):
    column_list: tuple[str, ...] = ()
    kind = "unique"

    def __post_init__(self) -> None:
        super().__post_init__()
        if not self.column_list:
            raise ValueError("Unique needs at least one column")

    @property
    def columns(self) -> tuple[str, ...]:
        return tuple(self.column_list)

    def _failing_sql(self) -> tuple[str, list[Any]]:
        cols = ", ".join(self.columns)
        not_null = " AND ".join(f"{c} IS NOT NULL" for c in self.columns)
        return (
            f"({cols}) IN (SELECT ({cols}) FROM {self.table} WHERE {not_null} "
            f"GROUP BY {cols} HAVING count(*) > 1)",
            [],
        )


@dataclass(frozen=True)
class InRange(Expectation):
    column: str = ""
    min: float | int | str | None = None
    max: float | int | str | None = None
    kind = "in_range"

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.min is None and self.max is None:
            raise ValueError("InRange needs min, max or both")

    @property
    def columns(self) -> tuple[str, ...]:
        return (self.column,)

    def _failing_sql(self) -> tuple[str, list[Any]]:
        parts, params = [], []
        if self.min is not None:
            parts.append(f"{self.column} < ?")
            params.append(self.min)
        if self.max is not None:
            parts.append(f"{self.column} > ?")
            params.append(self.max)
        return f"{self.column} IS NOT NULL AND ({' OR '.join(parts)})", params


@dataclass(frozen=True)
class AcceptedValues(Expectation):
    column: str = ""
    values: Sequence[Any] = ()
    kind = "accepted_values"

    def __post_init__(self) -> None:
        super().__post_init__()
        if not self.values:
            raise ValueError("AcceptedValues needs at least one value")

    @property
    def columns(self) -> tuple[str, ...]:
        return (self.column,)

    def _failing_sql(self) -> tuple[str, list[Any]]:
        marks = ", ".join("?" for _ in self.values)
        return f"{self.column} IS NOT NULL AND {self.column} NOT IN ({marks})", list(self.values)


def _table_exists(con: duckdb.DuckDBPyConnection, table: str) -> bool:
    schema, name = table.split(".", 1)
    return bool(con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? "
        "AND table_name = ?", [schema, name]).fetchone()[0])


@dataclass(frozen=True)
class References(Expectation):
    """Every non-NULL ``column`` value exists in ``ref_table.ref_column`` (a foreign key)."""

    column: str = ""
    ref_table: str = ""
    ref_column: str = ""
    kind = "references"

    def __post_init__(self) -> None:
        super().__post_init__()
        if not (self.column and self.ref_table and self.ref_column):
            raise ValueError("References needs column, ref_table and ref_column")

    @property
    def columns(self) -> tuple[str, ...]:
        return (self.column,)

    @property
    def label(self) -> str:
        return self.name or f"references:{self.column}->{self.ref_table}"

    def _failing_sql(self) -> tuple[str, list[Any]]:
        # NOT IN over the non-NULL keys only: a NULL key would make NOT IN pass everything.
        return (
            f"{self.column} IS NOT NULL AND {self.column} NOT IN "
            f"(SELECT {self.ref_column} FROM {self.ref_table} "
            f"WHERE {self.ref_column} IS NOT NULL)",
            [],
        )

    def run(self, con: duckdb.DuckDBPyConnection) -> ExpectationResult:
        if "." in self.ref_table and not _table_exists(con, self.ref_table):
            return ExpectationResult(
                self.label, self.table, self.kind, self.columns, True, 0, 0, self.mostly,
                severity=self.severity, skipped=True,
                note=f"{self.ref_table} does not exist (run `lakehouse seed`)",
            )
        return super().run(con)


@dataclass(frozen=True)
class Reconciles(Expectation):
    """``SELECT expr FROM table`` equals ``SELECT ref_expr FROM ref_table`` (within
    ``tolerance``). Without ``ref_table``, ``ref_expr`` is a constant expression.

    Used to prove that a derived table neither loses nor duplicates data, e.g. a fact
    has as many rows as its silver source. ``failing_rows`` is the absolute difference
    (rounded up to at least 1 when it is a non-integer above the tolerance); the sample
    holds ``(value, expected)``. ``mostly`` does not apply: totals either match or not.
    """

    expr: str = "count(*)"
    ref_table: str | None = None
    ref_expr: str = "count(*)"
    tolerance: float = 0.0
    kind = "reconciles"

    def __post_init__(self) -> None:
        super().__post_init__()
        if self.tolerance < 0:
            raise ValueError("tolerance must be >= 0")

    @property
    def columns(self) -> tuple[str, ...]:
        return (self.expr,)

    @property
    def label(self) -> str:
        target = f"{self.ref_table}.{self.ref_expr}" if self.ref_table else self.ref_expr
        return self.name or f"reconciles:{self.expr}={target}"

    def run(self, con: duckdb.DuckDBPyConnection) -> ExpectationResult:
        result = ExpectationResult(
            self.label, self.table, self.kind, self.columns, False, 0, 0, self.mostly,
            severity=self.severity,
        )
        if self.ref_table and not _table_exists(con, self.ref_table):
            result.passed, result.skipped = True, True
            result.note = f"{self.ref_table} does not exist"
            return result
        source = f" FROM {self.ref_table}" if self.ref_table else ""
        try:
            value = con.execute(f"SELECT {self.expr} FROM {self.table}").fetchone()[0]
            expected = con.execute(f"SELECT {self.ref_expr}{source}").fetchone()[0]
        except duckdb.Error as exc:
            result.error = f"{type(exc).__name__}: {exc}".splitlines()[0]
            return result
        value = 0 if value is None else value
        expected = 0 if expected is None else expected
        diff = abs(float(value) - float(expected))
        result.passed = diff <= self.tolerance + 1e-9
        result.total_rows = int(round(abs(float(expected))))
        result.failing_rows = 0 if result.passed else max(1, int(round(diff)))
        result.sample = [(value, expected)]
        return result


def reconciles(
    table: str, expr: str, ref_table: str | None, ref_expr: str | None = None, **kw
) -> Reconciles:
    return Reconciles(table, expr=expr, ref_table=ref_table, ref_expr=ref_expr or expr, **kw)


def references(
    table: str, column: str, ref_table: str, ref_column: str | None = None, **kw
) -> References:
    return References(table, column=column, ref_table=ref_table,
                      ref_column=ref_column or column, **kw)


def not_null(table: str, column: str, **kw) -> NotNull:
    return NotNull(table, column=column, **kw)


def unique(table: str, *columns: str, **kw) -> Unique:
    return Unique(table, column_list=tuple(columns), **kw)


def in_range(table: str, column: str, min=None, max=None, **kw) -> InRange:  # noqa: A002
    return InRange(table, column=column, min=min, max=max, **kw)


def accepted_values(table: str, column: str, values: Sequence[Any], **kw) -> AcceptedValues:
    return AcceptedValues(table, column=column, values=tuple(values), **kw)
