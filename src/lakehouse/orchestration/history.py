"""Pipeline run history and duration metrics (``lakehouse runs``).

Every ``lakehouse run`` (and ``lakehouse backfill --build``) records its result in the
same DuckDB file:

* ``ops.pipeline_runs``: one row per run (status, timings, step counts, trigger);
* ``ops.pipeline_step_runs``: one row per step of each run (status, attempts, timings,
  error).

Recording the same ``run_id`` again (e.g. a re-run with ``--run-id``) replaces it.
From the history, :func:`step_stats` and :func:`run_stats` compute duration metrics
over the most recent runs (average, median, p95, max, success rate) and flag a step as
**slow** when its latest successful duration exceeds ``slow_factor`` times its median.
See ``docs/run-history.md``.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

import duckdb

from lakehouse.orchestration.dag import STATUSES, DagRun

log = logging.getLogger(__name__)

#: A step is slow when its last successful duration is above slow_factor x its median
#: (and above min_slow_s, so sub-second jitter never counts).
DEFAULT_SLOW_FACTOR = 2.0
DEFAULT_MIN_SLOW_S = 1.0
DEFAULT_WINDOW = 30


def ensure_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS ops")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
            run_id VARCHAR PRIMARY KEY, pipeline VARCHAR, status VARCHAR,
            started_at TIMESTAMP, finished_at TIMESTAMP, duration_s DOUBLE,
            steps INTEGER, succeeded INTEGER, failed INTEGER, skipped INTEGER,
            upstream_failed INTEGER, not_run INTEGER, trigger VARCHAR, params JSON
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS ops.pipeline_step_runs (
            run_id VARCHAR, pipeline VARCHAR, step VARCHAR, step_order INTEGER,
            status VARCHAR, attempts INTEGER, started_at TIMESTAMP, finished_at TIMESTAMP,
            duration_s DOUBLE, error VARCHAR
        )
        """
    )


def _utc(ts: datetime | None) -> datetime | None:
    if ts is None or ts.tzinfo is None:
        return ts
    return ts.astimezone(timezone.utc).replace(tzinfo=None)


def record_run(con: duckdb.DuckDBPyConnection, run: DagRun, *, pipeline: str | None = None,
               trigger: str | None = None, params: dict[str, Any] | None = None) -> None:
    """Store ``run`` and its steps (replacing an earlier record of the same run id)."""
    ensure_tables(con)
    name = pipeline or run.pipeline or "pipeline"
    counts = {st: len(run.by_status(st)) for st in STATUSES}
    started = _utc(run.started_at)
    finished = _utc(run.finished_at)
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("DELETE FROM ops.pipeline_step_runs WHERE run_id = ?", [run.run_id])
        con.execute("DELETE FROM ops.pipeline_runs WHERE run_id = ?", [run.run_id])
        con.execute(
            "INSERT INTO ops.pipeline_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [run.run_id, name, "success" if run.ok else "failed", started, finished,
             run.duration_s, len(run.steps), counts["success"], counts["failed"],
             counts["skipped"], counts["upstream_failed"], counts["not_run"], trigger,
             json.dumps(params or {}, default=str)])
        con.executemany(
            "INSERT INTO ops.pipeline_step_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [[run.run_id, name, s.name, i, s.status, s.attempts, _utc(s.started_at),
              _utc(s.finished_at), s.duration_s, s.error]
             for i, s in enumerate(run.steps, 1)])
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    log.info("Recorded pipeline run %s (%s)", run.run_id, name,
             extra={"pipeline": name, "ok": run.ok, "duration_s": run.duration_s})


def _rows(con: duckdb.DuckDBPyConnection, sql: str, params: list) -> list[dict[str, Any]]:
    cur = con.execute(sql, params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def run_history(con: duckdb.DuckDBPyConnection, limit: int = 20, *,
                pipeline: str | None = None, status: str | None = None
                ) -> list[dict[str, Any]]:
    """Recorded runs, newest first."""
    ensure_tables(con)
    where, params = [], []
    if pipeline:
        where.append("pipeline = ?")
        params.append(pipeline)
    if status:
        where.append("status = ?")
        params.append(status)
    clause = f"WHERE {' AND '.join(where)}" if where else ""
    rows = _rows(con, f"SELECT * FROM ops.pipeline_runs {clause} "
                      "ORDER BY started_at DESC, run_id DESC LIMIT ?", [*params, limit])
    for r in rows:
        r["params"] = json.loads(r["params"]) if r["params"] else {}
    return rows


def run_steps(con: duckdb.DuckDBPyConnection, run_id: str) -> list[dict[str, Any]]:
    """The steps of one run, in execution order (empty if the run is unknown)."""
    ensure_tables(con)
    return _rows(con, "SELECT * FROM ops.pipeline_step_runs WHERE run_id = ? "
                      "ORDER BY step_order", [run_id])


def _round(value: float | None, digits: int = 3) -> float | None:
    return None if value is None else round(value, digits)


def step_stats(con: duckdb.DuckDBPyConnection, *, last: int = DEFAULT_WINDOW,
               pipeline: str | None = None, slow_factor: float = DEFAULT_SLOW_FACTOR,
               min_slow_s: float = DEFAULT_MIN_SLOW_S) -> list[dict[str, Any]]:
    """Duration metrics per step over its ``last`` recorded runs.

    Durations (avg, median, p95, max) are of **successful** executions only, so a step
    that fails fast does not look quick. ``runs`` counts every execution in the window
    that actually started (``success`` or ``failed``); ``success_rate_pct`` is
    successes / runs. ``last_duration_s`` is the latest successful duration and
    ``slow`` is true when it is above both ``slow_factor`` x the median and
    ``min_slow_s``.
    """
    ensure_tables(con)
    if last < 1:
        raise ValueError("last must be at least 1")
    clause, params = ("AND pipeline = ?", [pipeline]) if pipeline else ("", [])
    rows = _rows(con, f"""
        WITH ranked AS (
            SELECT *, row_number() OVER (
                PARTITION BY pipeline, step ORDER BY started_at DESC, run_id DESC) AS rn
            FROM ops.pipeline_step_runs
            WHERE status IN ('success', 'failed') {clause}
        ), win AS (SELECT * FROM ranked WHERE rn <= ?)
        SELECT pipeline, step,
               count(*) AS runs,
               count(*) FILTER (WHERE status = 'success') AS successes,
               count(*) FILTER (WHERE status = 'failed') AS failures,
               avg(duration_s) FILTER (WHERE status = 'success') AS avg_s,
               quantile_cont(duration_s, 0.5) FILTER (WHERE status = 'success') AS median_s,
               quantile_cont(duration_s, 0.95) FILTER (WHERE status = 'success') AS p95_s,
               max(duration_s) FILTER (WHERE status = 'success') AS max_s,
               arg_max(duration_s, started_at) FILTER (WHERE status = 'success')
                   AS last_duration_s,
               arg_min(status, rn) AS last_status,
               max(started_at) AS last_started_at,
               min(step_order) AS step_order
        FROM win GROUP BY pipeline, step
        ORDER BY pipeline, step_order, step
        """, [*params, last])
    for r in rows:
        r["success_rate_pct"] = round(100.0 * r["successes"] / r["runs"], 1)
        for k in ("avg_s", "median_s", "p95_s", "max_s", "last_duration_s"):
            r[k] = _round(r[k])
        median, latest = r["median_s"], r["last_duration_s"]
        r["slow"] = bool(latest is not None and median is not None and r["successes"] > 1
                         and latest > min_slow_s and latest > slow_factor * median)
        del r["step_order"]
    return rows


def run_stats(con: duckdb.DuckDBPyConnection, *, last: int = DEFAULT_WINDOW,
              pipeline: str | None = None) -> dict[str, Any]:
    """Whole-run metrics over the ``last`` recorded runs (all pipelines unless given)."""
    ensure_tables(con)
    if last < 1:
        raise ValueError("last must be at least 1")
    clause, params = ("WHERE pipeline = ?", [pipeline]) if pipeline else ("", [])
    row = _rows(con, f"""
        WITH win AS (
            SELECT * FROM ops.pipeline_runs {clause}
            ORDER BY started_at DESC, run_id DESC LIMIT ?
        )
        SELECT count(*) AS runs,
               count(*) FILTER (WHERE status = 'success') AS successes,
               count(*) FILTER (WHERE status = 'failed') AS failures,
               avg(duration_s) AS avg_s,
               quantile_cont(duration_s, 0.5) AS median_s,
               quantile_cont(duration_s, 0.95) AS p95_s,
               max(duration_s) AS max_s,
               min(started_at) AS first_started_at,
               max(started_at) AS last_started_at,
               arg_max(status, started_at) AS last_status
        FROM win
        """, [*params, last])[0]
    row["success_rate_pct"] = (round(100.0 * row["successes"] / row["runs"], 1)
                               if row["runs"] else None)
    for k in ("avg_s", "median_s", "p95_s", "max_s"):
        row[k] = _round(row[k])
    return row
