"""Backfill bronze for a date range, one window at a time (``lakehouse backfill``).

A backfill reloads history that the daily incremental run never fetched (or fetched
with a cap), without touching the incremental position:

* the range ``start``..``end`` (both inclusive) is split into **windows** of a day, a
  week or a calendar month; each window is a half-open interval ``[lo, hi)``;
* each window is one SoQL query, ``<column> >= 'lo' AND <column> < 'hi'``, on the
  source's ``event_column`` (``--by event``, the default) or its ``incremental_column``
  (``--by updated``);
* the records are appended to bronze like any ingestion run, under the run id
  ``<backfill id>-<source>-<YYYYMMDD of lo>``, but **without a watermark**, so a
  backfill of old data never makes the next incremental run skip records;
* every window is logged in ``bronze._backfill_log``; a window that already succeeded
  for the same source, column and bounds is skipped on the next backfill (``force``
  reloads it), so an interrupted backfill can simply be re-run;
* a failed window is logged and the backfill moves on (``fail_fast`` stops instead).

Bronze is append-only and silver picks up new bronze rows by ``ingested_at``, so the
reloaded records reach silver and gold on the next ``lakehouse run`` (or with
``lakehouse backfill --build``). See ``docs/backfill.md``.
"""

from __future__ import annotations

import calendar
import json
import logging
import re
import time
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from lakehouse.config import SourceConfig
from lakehouse.fixtures import FIXTURE_FILES
from lakehouse.logging_setup import run_context
from lakehouse.storage.bronze import BronzeStore

log = logging.getLogger(__name__)

CHUNKS = ("day", "week", "month")
BY = ("event", "updated")
#: Per-window record cap; a window that reaches it is reported as truncated.
DEFAULT_MAX_RECORDS = 50_000

_COLUMN = re.compile(r"^:?[A-Za-z_][A-Za-z0-9_]*$")

BACKFILL_LOG_DDL = """
CREATE TABLE IF NOT EXISTS bronze._backfill_log (
    backfill_id   VARCHAR,
    source        VARCHAR,
    column_name   VARCHAR,
    window_start  DATE,
    window_end    DATE,
    status        VARCHAR,
    records       BIGINT,
    truncated     BOOLEAN,
    run_id        VARCHAR,
    error         VARCHAR,
    started_at    TIMESTAMP,
    finished_at   TIMESTAMP
)
"""


class BackfillError(ValueError):
    """The backfill request is invalid (dates, chunk, column, source)."""


@dataclass(frozen=True)
class Window:
    """A half-open date interval ``[start, end)``."""

    start: date
    end: date

    @property
    def last_day(self) -> date:
        return self.end - timedelta(days=1)

    def __str__(self) -> str:
        if self.end - self.start == timedelta(days=1):
            return self.start.isoformat()
        return f"{self.start.isoformat()}..{self.last_day.isoformat()}"


def parse_date(value: str | date) -> date:
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise BackfillError(f"invalid date {value!r} (expected YYYY-MM-DD)") from None


def date_windows(start: date | str, end: date | str, chunk: str = "month") -> list[Window]:
    """Split ``start``..``end`` (both inclusive) into windows.

    ``day`` and ``week`` windows are 1 and 7 days long, counted from ``start``; ``month``
    windows follow calendar months. The first and last windows are clipped to the range.
    """
    start, end = parse_date(start), parse_date(end)
    if chunk not in CHUNKS:
        raise BackfillError(f"chunk must be one of {', '.join(CHUNKS)}, not {chunk!r}")
    if end < start:
        raise BackfillError(f"end {end} is before start {start}")
    stop = end + timedelta(days=1)
    windows, lo = [], start
    while lo < stop:
        if chunk == "day":
            hi = lo + timedelta(days=1)
        elif chunk == "week":
            hi = lo + timedelta(days=7)
        else:
            days = calendar.monthrange(lo.year, lo.month)[1]
            hi = lo.replace(day=1) + timedelta(days=days)
        hi = min(hi, stop)
        windows.append(Window(lo, hi))
        lo = hi
    return windows


def backfill_column(src: SourceConfig, by: str = "event") -> str:
    """The column a backfill of ``src`` filters on."""
    if by not in BY:
        raise BackfillError(f"by must be one of {', '.join(BY)}, not {by!r}")
    column = (src.event_column if by == "event" else None) or src.incremental_column
    if not column:
        raise BackfillError(
            f"source {src.name!r} has no event_column or incremental_column to backfill on")
    if not _COLUMN.match(column):
        raise BackfillError(f"source {src.name!r}: unsupported column name {column!r}")
    return column


def _bound(d: date) -> str:
    return f"{d.isoformat()}T00:00:00"


def window_where(column: str, window: Window) -> str:
    """The SoQL condition selecting ``window`` on ``column``."""
    if not _COLUMN.match(column):
        raise BackfillError(f"unsupported column name {column!r}")
    return (f"{column} >= '{_bound(window.start)}' "
            f"AND {column} < '{_bound(window.end)}'")


def in_window(value: Any, window: Window) -> bool:
    """Whether an ISO date/timestamp string falls in ``window`` (for fixture runs)."""
    if value is None or value == "":
        return False
    text = str(value).replace(" ", "T")[:19]
    if len(text) == 10:
        text += "T00:00:00"
    return _bound(window.start) <= text < _bound(window.end)


@dataclass
class BackfillOptions:
    sources: Mapping[str, SourceConfig]
    start: date | str
    end: date | str
    chunk: str = "month"
    by: str = "event"
    max_records: int | None = DEFAULT_MAX_RECORDS  # per window
    fixtures_dir: Path | str | None = None  # filter fixture files instead of the API
    client_factory: Callable[[], Any] | None = None  # () -> SocrataClient-like
    force: bool = False  # reload windows that already succeeded
    fail_fast: bool = False  # stop at the first failed window

    def __post_init__(self) -> None:
        self.start, self.end = parse_date(self.start), parse_date(self.end)
        if not self.sources:
            raise BackfillError("No sources to backfill")
        if self.max_records is not None and self.max_records < 1:
            raise BackfillError("max_records must be at least 1")


@dataclass
class PlannedWindow:
    source: str
    column: str
    window: Window
    where: str


def plan_backfill(opts: BackfillOptions) -> list[PlannedWindow]:
    """Every (source, window) the backfill will load, in order. Validates the request."""
    windows = date_windows(opts.start, opts.end, opts.chunk)
    plan = []
    for src in opts.sources.values():
        column = backfill_column(src, opts.by)
        plan.extend(PlannedWindow(src.name, column, w, window_where(column, w))
                    for w in windows)
    return plan


@dataclass
class WindowRun:
    source: str
    column: str
    window: Window
    status: str  # success | failed | skipped | not_run
    records: int = 0
    truncated: bool = False
    run_id: str | None = None
    error: str | None = None
    duration_s: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["window"] = {"start": self.window.start.isoformat(),
                         "end": self.window.end.isoformat()}
        return out


@dataclass
class BackfillResult:
    backfill_id: str
    windows: list[WindowRun] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not any(w.status in ("failed", "not_run") for w in self.windows)

    @property
    def records(self) -> int:
        return sum(w.records for w in self.windows)

    def by_status(self, status: str) -> list[WindowRun]:
        return [w for w in self.windows if w.status == status]

    def summary(self) -> str:
        counts = {s: len(self.by_status(s)) for s in ("success", "skipped", "failed",
                                                      "not_run")}
        parts = [f"{n} {s.replace('_', ' ')}" for s, n in counts.items() if n]
        truncated = sum(w.truncated for w in self.windows)
        if truncated:
            parts.append(f"{truncated} truncated")
        return (f"{len(self.windows)} windows ({', '.join(parts) or 'none'}), "
                f"{self.records} records")

    def to_dict(self) -> dict[str, Any]:
        return {"backfill_id": self.backfill_id, "ok": self.ok, "records": self.records,
                "windows": [w.to_dict() for w in self.windows]}


def new_backfill_id() -> str:
    return f"backfill-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"


def ensure_log(store: BronzeStore) -> None:
    store.con.execute(BACKFILL_LOG_DDL)


def completed_windows(store: BronzeStore, source: str, column: str) -> dict[Window, str]:
    """Windows already loaded successfully for ``source`` on ``column`` -> backfill id."""
    ensure_log(store)
    rows = store.con.execute(
        "SELECT window_start, window_end, max(backfill_id) FROM bronze._backfill_log "
        "WHERE source = ? AND column_name = ? AND status = 'success' "
        "GROUP BY window_start, window_end", [source, column]).fetchall()
    return {Window(lo, hi): bid for lo, hi, bid in rows}


def backfill_history(store: BronzeStore, source: str | None = None) -> list[dict[str, Any]]:
    """Logged windows, newest first."""
    ensure_log(store)
    where, params = ("WHERE source = ?", [source]) if source else ("", [])
    cur = store.con.execute(
        f"SELECT * FROM bronze._backfill_log {where} "
        "ORDER BY started_at DESC, source, window_start DESC", params)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _fixture_records(opts: BackfillOptions, src: SourceConfig) -> list[dict]:
    if src.name not in FIXTURE_FILES:
        raise BackfillError(f"No fixture file for source {src.name!r}")
    return json.loads((Path(opts.fixtures_dir) / FIXTURE_FILES[src.name]).read_text())


def run_backfill(store: BronzeStore, opts: BackfillOptions, *,
                 backfill_id: str | None = None,
                 clock: Callable[[], float] = time.monotonic) -> BackfillResult:
    """Load every planned window into bronze; see the module docstring."""
    plan = plan_backfill(opts)
    if opts.fixtures_dir is None and opts.client_factory is None:
        raise BackfillError("No API client configured (use fixtures_dir offline)")
    ensure_log(store)
    result = BackfillResult(backfill_id or new_backfill_id())
    fixtures: dict[str, list[dict]] = {}
    done: dict[tuple[str, str], dict[Window, str]] = {}
    stopped = False
    log.info("Backfill %s: %d windows", result.backfill_id, len(plan),
             extra={"backfill_id": result.backfill_id, "windows": len(plan)})
    for item in plan:
        src = opts.sources[item.source]
        run = WindowRun(item.source, item.column, item.window, "not_run")
        result.windows.append(run)
        if stopped:
            run.error = "stopped by fail_fast"
            continue
        key = (item.source, item.column)
        if key not in done:
            done[key] = {} if opts.force else completed_windows(store, *key)
        if item.window in done[key]:
            run.status = "skipped"
            run.error = f"already loaded by {done[key][item.window]}"
            continue
        run.run_id = f"{result.backfill_id}-{item.source}-{item.window.start:%Y%m%d}"
        started, t0 = _now(), clock()
        with run_context(run.run_id):
            try:
                if opts.fixtures_dir is not None:
                    if item.source not in fixtures:
                        fixtures[item.source] = _fixture_records(opts, src)
                    records = [r for r in fixtures[item.source]
                               if in_window(r.get(item.column), item.window)]
                    if opts.max_records is not None:
                        records = records[:opts.max_records]
                    stats = None
                else:
                    client = opts.client_factory()
                    records = list(client.fetch(src, max_records=opts.max_records,
                                                where=item.where))
                    stats = getattr(client, "stats", None)
                run.truncated = (opts.max_records is not None
                                 and len(records) >= opts.max_records)
                run.records = store.write(
                    src.name, records, primary_key=src.primary_key,
                    incremental_column=src.incremental_column, run_id=run.run_id,
                    request_stats=stats, record_watermark=False)
                run.status = "success"
                if run.truncated:
                    log.warning(
                        "Backfill window %s of %s hit the %d-record cap; use a smaller "
                        "--chunk or a higher --max-records", item.window, src.name,
                        opts.max_records, extra={"source": src.name})
            except Exception as exc:  # noqa: BLE001 - logged and reported per window
                run.status = "failed"
                run.error = f"{type(exc).__name__}: {exc}"
                log.error("Backfill window %s of %s failed: %s", item.window, src.name,
                          run.error, extra={"source": src.name})
                stopped = opts.fail_fast
        run.duration_s = round(clock() - t0, 3)
        store.con.execute(
            "INSERT INTO bronze._backfill_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [result.backfill_id, item.source, item.column, item.window.start,
             item.window.end, run.status, run.records, run.truncated, run.run_id,
             run.error, started, _now()])
    log.info("Backfill %s finished: %s", result.backfill_id, result.summary(),
             extra={"backfill_id": result.backfill_id, "ok": result.ok})
    return result
