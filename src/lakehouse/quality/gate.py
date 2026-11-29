"""Severity-aware check runs and fail-fast gating.

``run_gated`` runs freshness, then expectations (one at a time), then anomalies, and with
``fail_fast=True`` stops at the first **error-severity** failure: the remaining checks
are not run, which saves time and makes the first broken thing the one that is
reported. Warnings never stop a run.

``DataQualityError`` is raised by the silver DQ gate (``lakehouse silver --dq-gate``) when a
freshly built table fails an error-severity expectation, so the transform runner marks
the step failed and skips everything downstream of it. See ``docs/severity.md``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field

import duckdb

from lakehouse.config import SourceConfig
from lakehouse.quality import results as qr
from lakehouse.quality.anomalies import run_checks as run_anomalies
from lakehouse.quality.freshness import check_all as check_freshness
from lakehouse.quality.suites import SUITES, SuiteResult, _exists, run_suite
from lakehouse.storage.bronze import BronzeStore


class DataQualityError(RuntimeError):
    """An error-severity data-quality check failed."""

    def __init__(self, table: str, failures: list[str]):
        super().__init__(f"{table}: {len(failures)} error-severity check(s) failed: "
                         + ", ".join(failures))
        self.table = table
        self.failures = failures


@dataclass
class GatedRun:
    rows: list[qr.ResultRow] = field(default_factory=list)
    stopped_at: qr.ResultRow | None = None  # the failure that stopped a fail-fast run

    @property
    def errors(self) -> list[qr.ResultRow]:
        return [r for r in self.rows if r.status == "fail"]

    @property
    def warnings(self) -> list[qr.ResultRow]:
        return [r for r in self.rows if r.status == "warn"]


def run_gated(
    store: BronzeStore,
    sources: Mapping[str, SourceConfig],
    fail_fast: bool = False,
    anomaly_severity: str = "warn",
) -> GatedRun:
    run = GatedRun()

    def add(rows: list[qr.ResultRow]) -> bool:
        for row in rows:
            run.rows.append(row)
            if fail_fast and row.status == "fail":
                run.stopped_at = row
                return True
        return False

    if add(qr.from_freshness(check_freshness(store, sources))):
        return run
    for table, expectations in SUITES.items():
        if not _exists(store.con, table):
            add(qr.from_suites([SuiteResult(table, skipped=True)]))
            continue
        for exp in expectations:
            if add(qr.from_suites([SuiteResult(table, results=[exp.run(store.con)])])):
                return run
    add(qr.from_anomalies(run_anomalies(store.con), severity=anomaly_severity))
    return run


def gate_table(con: duckdb.DuckDBPyConnection, table: str) -> SuiteResult | None:
    """Run ``table``'s suite; raise ``DataQualityError`` on any error-severity failure."""
    if table not in SUITES:
        return None
    suite = run_suite(con, table)
    if suite.errors:
        raise DataQualityError(table, [r.name for r in suite.errors])
    return suite
