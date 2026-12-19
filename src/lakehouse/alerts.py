"""Alerting hooks: notify when a pipeline run fails or data-quality checks fail.

An :class:`Alert` is built from a finished pipeline run (:func:`from_pipeline_run`) or
from data-quality suite results (:func:`from_suites`), and delivered to every
configured **sink** by :func:`dispatch`:

* :class:`LogSink`: a log record (``ERROR`` / ``WARNING``), always on;
* :class:`FileSink`: one JSON line per alert appended to a file;
* :class:`WebhookSink`: an HTTP POST, as plain JSON or as a Slack-compatible
  ``{"text": ...}`` message (Slack, Mattermost, Teams workflows, ...);
* :class:`GitHubSink`: ``::error`` / ``::warning`` workflow commands, which GitHub
  Actions shows as annotations on the run.

A sink that fails (network error, bad file path) is logged and reported in the
delivery results; it never fails the pipeline or hides the original problem.
Delivered alerts are stored in ``ops.alerts`` with their delivery results.
See ``docs/alerting.md``.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol, TextIO

import duckdb
import requests

log = logging.getLogger(__name__)

#: Environment variables read by the CLI: a default webhook URL and its payload format.
WEBHOOK_ENV = "LAKEHOUSE_ALERT_WEBHOOK"
FORMAT_ENV = "LAKEHOUSE_ALERT_FORMAT"
KINDS = ("pipeline_failed", "dq_failure", "dq_warning")
SEVERITIES = ("error", "warning")
WEBHOOK_FORMATS = ("json", "slack")
#: At most this many failed checks or steps are listed in a message.
MAX_ITEMS = 10


@dataclass
class Alert:
    kind: str  # pipeline_failed | dq_failure | dq_warning
    severity: str  # error | warning
    title: str
    message: str
    run_id: str | None = None
    source: str = "lakehouse"  # what raised it: run, dq, ...
    details: dict[str, Any] = field(default_factory=dict)
    created_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc).replace(tzinfo=None))

    def __post_init__(self) -> None:
        if self.kind not in KINDS:
            raise ValueError(f"kind must be one of {KINDS}, not {self.kind!r}")
        if self.severity not in SEVERITIES:
            raise ValueError(f"severity must be one of {SEVERITIES}, not {self.severity!r}")

    def to_dict(self) -> dict[str, Any]:
        out = asdict(self)
        out["created_at"] = self.created_at.isoformat() + "Z"
        return out

    def text(self) -> str:
        """A short human-readable rendering (Slack text, log line)."""
        icon = ":rotating_light:" if self.severity == "error" else ":warning:"
        run = f" (run `{self.run_id}`)" if self.run_id else ""
        return f"{icon} *{self.title}*{run}\n{self.message}"


def _bullets(items: Sequence[str]) -> str:
    shown = [f"- {item}" for item in items[:MAX_ITEMS]]
    if len(items) > MAX_ITEMS:
        shown.append(f"- ... and {len(items) - MAX_ITEMS} more")
    return "\n".join(shown)


# ----------------------------------------------------------------------- builders


def _is_dq_step(step) -> bool:
    if step.name == "gold_checks":
        return True
    return step.name == "silver" and "DataQualityError" in (step.error or "")


def from_pipeline_run(run, pipeline: str | None = None) -> list[Alert]:
    """Alerts for a finished :class:`~lakehouse.orchestration.dag.DagRun`.

    A successful run gives none. A failed run gives one ``pipeline_failed`` alert
    listing the failed, blocked and not-run steps, plus one ``dq_failure`` alert when
    the failure is a data-quality one (the gold checks, or the silver DQ gate).
    """
    if run.ok:
        return []
    name = pipeline or getattr(run, "pipeline", "") or "pipeline"
    failed = [s for s in run.steps if s.status == "failed"]
    blocked = [s for s in run.steps if s.status in ("upstream_failed", "not_run")]
    lines = [f"{s.name}: {s.error or 'failed'}" for s in failed]
    lines += [f"{s.name}: {s.status.replace('_', ' ')}" for s in blocked]
    alerts = [Alert(
        "pipeline_failed", "error", f"Pipeline {name} failed",
        f"{run.summary()} in {run.duration_s:.2f}s.\n{_bullets(lines)}",
        run_id=run.run_id, source="run",
        details={"pipeline": name, "failed_steps": [s.name for s in failed],
                 "blocked_steps": [s.name for s in blocked],
                 "errors": {s.name: s.error for s in failed}},
    )]
    dq_steps = [s for s in failed if _is_dq_step(s)]
    if dq_steps:
        alerts.append(Alert(
            "dq_failure", "error", f"Data-quality checks failed in pipeline {name}",
            _bullets([f"{s.name}: {s.error}" for s in dq_steps]),
            run_id=run.run_id, source="run",
            details={"pipeline": name, "steps": [s.name for s in dq_steps]},
        ))
    return alerts


def from_suites(suites: Iterable, *, run_id: str | None = None,
                warnings: bool = False, source: str = "dq") -> list[Alert]:
    """Alerts for data-quality suite results: one ``dq_failure`` for all error-severity
    failures and, with ``warnings``, one ``dq_warning`` for warning-severity ones."""
    suites = list(suites)
    out = []
    for kind, severity, attr in (("dq_failure", "error", "errors"),
                                 ("dq_warning", "warning", "warnings")):
        if kind == "dq_warning" and not warnings:
            continue
        found = [(s.table, r) for s in suites for r in getattr(s, attr)]
        if not found:
            continue
        tables = sorted({t for t, _ in found})
        lines = [f"{t}: {r.name}" + (f" ({r.failing_rows}/{r.total_rows} rows)"
                                     if r.total_rows else "")
                 for t, r in found]
        noun = "check" if len(found) == 1 else "checks"
        out.append(Alert(
            kind, severity,
            f"{len(found)} data-quality {noun} failed ({severity}) on "
            f"{len(tables)} table{'s' if len(tables) > 1 else ''}",
            _bullets(lines), run_id=run_id, source=source,
            details={"tables": tables,
                     "checks": [{"table": t, "check": r.name,
                                 "failing_rows": r.failing_rows,
                                 "total_rows": r.total_rows} for t, r in found]},
        ))
    return out


# -------------------------------------------------------------------------- sinks


class Sink(Protocol):
    name: str

    def send(self, alert: Alert) -> None: ...


class LogSink:
    name = "log"

    def send(self, alert: Alert) -> None:
        level = logging.ERROR if alert.severity == "error" else logging.WARNING
        log.log(level, "ALERT %s: %s", alert.kind, alert.title,
                extra={"alert_kind": alert.kind, "alert_run_id": alert.run_id})


class FileSink:
    """Append each alert as one JSON line."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.name = f"file:{self.path}"

    def send(self, alert: Alert) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(alert.to_dict(), default=str) + "\n")


class WebhookSink:
    """POST the alert: ``json`` sends ``alert.to_dict()``; ``slack`` sends
    ``{"text": alert.text()}`` (Slack incoming webhooks and compatible services)."""

    def __init__(self, url: str, fmt: str = "json", timeout: float = 10.0,
                 session: Any = None) -> None:
        if not url.startswith(("https://", "http://")):
            # the URL itself is not echoed: webhook URLs are secrets
            raise ValueError("webhook URL must start with http:// or https://")
        if fmt not in WEBHOOK_FORMATS:
            raise ValueError(f"format must be one of {WEBHOOK_FORMATS}, not {fmt!r}")
        self.url, self.fmt, self.timeout = url, fmt, timeout
        self.session = session or requests.Session()
        # never put the URL in logs or ops.alerts: webhook URLs are secrets
        self.name = f"webhook:{fmt}"

    def payload(self, alert: Alert) -> dict[str, Any]:
        return {"text": alert.text()} if self.fmt == "slack" else alert.to_dict()

    def send(self, alert: Alert) -> None:
        resp = self.session.post(self.url, json=self.payload(alert), timeout=self.timeout)
        resp.raise_for_status()


def _escape_data(text: str) -> str:
    return text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def _escape_property(text: str) -> str:
    return _escape_data(text).replace(":", "%3A").replace(",", "%2C")


class GitHubSink:
    """GitHub Actions workflow commands (``::error title=...::message``)."""

    name = "github"

    def __init__(self, stream: TextIO | None = None) -> None:
        self.stream = stream

    def send(self, alert: Alert) -> None:
        stream = self.stream or sys.stdout
        level = "error" if alert.severity == "error" else "warning"
        stream.write(f"::{level} title={_escape_property(alert.title)}::"
                     f"{_escape_data(alert.message)}\n")
        stream.flush()


# ----------------------------------------------------------------------- dispatch


@dataclass
class Delivery:
    sink: str
    ok: bool
    error: str | None = None


def dispatch(alerts: Iterable[Alert], sinks: Sequence[Sink]) -> list[tuple[Alert,
                                                                          list[Delivery]]]:
    """Send every alert to every sink; failures are logged, never raised."""
    out = []
    for alert in alerts:
        deliveries = []
        for sink in sinks:
            try:
                sink.send(alert)
                deliveries.append(Delivery(sink.name, True))
            except Exception as exc:  # noqa: BLE001 - alerting must not break the run
                error = f"{type(exc).__name__}: {exc}"
                if isinstance(sink, WebhookSink):
                    error = error.replace(sink.url, "<webhook>")
                deliveries.append(Delivery(sink.name, False, error))
                log.warning("Alert delivery to %s failed: %s", sink.name, error,
                            extra={"alert_kind": alert.kind})
        out.append((alert, deliveries))
    return out


def ensure_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS ops")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS ops.alerts (
            created_at TIMESTAMP, kind VARCHAR, severity VARCHAR, source VARCHAR,
            run_id VARCHAR, title VARCHAR, message VARCHAR, details JSON,
            delivered_to VARCHAR[], failed_sinks JSON
        )
        """
    )


def record_alerts(con: duckdb.DuckDBPyConnection,
                  sent: Iterable[tuple[Alert, list[Delivery]]]) -> int:
    """Store dispatched alerts in ``ops.alerts``; returns the number stored."""
    ensure_table(con)
    rows = [[a.created_at, a.kind, a.severity, a.source, a.run_id, a.title, a.message,
             json.dumps(a.details, default=str), [d.sink for d in ds if d.ok],
             json.dumps({d.sink: d.error for d in ds if not d.ok})]
            for a, ds in sent]
    if rows:
        con.executemany("INSERT INTO ops.alerts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    return len(rows)


def alert_history(con: duckdb.DuckDBPyConnection, limit: int = 20) -> list[dict[str, Any]]:
    ensure_table(con)
    cur = con.execute("SELECT * FROM ops.alerts ORDER BY created_at DESC LIMIT ?", [limit])
    cols = [d[0] for d in cur.description]
    rows = [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
    for r in rows:
        r["details"] = json.loads(r["details"]) if r["details"] else {}
        r["failed_sinks"] = json.loads(r["failed_sinks"]) if r["failed_sinks"] else {}
    return rows


def build_sinks(*, webhooks: Sequence[str] = (), webhook_format: str | None = None,
                files: Sequence[Path | str] = (), github: bool = False,
                env: dict[str, str] | None = None) -> list[Sink]:
    """The sinks for the CLI: always the log, plus files, webhooks (and the
    ``LAKEHOUSE_ALERT_WEBHOOK`` environment variable when set) and GitHub.
    ``webhook_format`` defaults to ``LAKEHOUSE_ALERT_FORMAT``, then ``json``."""
    env = os.environ if env is None else env
    webhook_format = webhook_format or env.get(FORMAT_ENV) or "json"
    urls = list(webhooks)
    if env.get(WEBHOOK_ENV) and env[WEBHOOK_ENV] not in urls:
        urls.append(env[WEBHOOK_ENV])
    sinks: list[Sink] = [LogSink()]
    sinks += [FileSink(p) for p in files]
    sinks += [WebhookSink(u, webhook_format) for u in urls]
    if github:
        sinks.append(GitHubSink())
    return sinks
