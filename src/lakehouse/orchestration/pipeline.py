"""The standard lakehouse pipeline as a DAG, run by ``lakehouse run``.

::

    ingest_<source> (one per source) ──┐
                                       ├─> silver ─> gold ─> gold_checks
    (reference seeds load inside silver)┘

* ``ingest_<source>``: new records from the Socrata API since the source's watermark
  (``full_refresh`` ignores it), or the source's offline fixture file
  (``fixtures_dir``). Retried as a whole with ``ingest_retry`` on network errors; the
  HTTP client already retries single requests.
* ``silver``: every silver transform, reference seeds included (the silver registry).
  Fails if any transform fails; sources never ingested are skipped, not failed.
* ``gold``: dimensions, facts and aggregates (``build_all``); missing inputs skip.
* ``gold_checks``: the gold suites (grain, keys, reconciliation); an error-severity
  failure fails the step and therefore the run.

Everything runs on one DuckDB connection under one run id, which ingestion stamps on
the bronze rows it writes. See ``docs/run.md``.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import requests

from lakehouse.config import SourceConfig
from lakehouse.fixtures import FIXTURE_FILES
from lakehouse.orchestration.dag import Dag, DagRun, RetryPolicy, RunContext, Step
from lakehouse.storage.bronze import BronzeStore

log = logging.getLogger(__name__)

#: Retry a whole source after network trouble: 3 attempts, 60 s then 120 s apart.
DEFAULT_INGEST_RETRY = RetryPolicy(
    max_attempts=3, delay_s=60, backoff=2,
    retry_on=(requests.RequestException, ConnectionError, TimeoutError),
)


class PipelineError(RuntimeError):
    """A pipeline step finished but its outcome is a failure (e.g. a DQ error)."""


@dataclass
class PipelineOptions:
    sources: Mapping[str, SourceConfig]
    fixtures_dir: Path | str | None = None  # read fixture files instead of the API
    max_records: int = 5000
    full_refresh: bool = False  # ignore watermarks; rebuild silver from scratch
    dq_gate: bool = False  # silver DQ suites gate each silver build
    gold: bool = True
    gold_checks: bool = True
    ingest_retry: RetryPolicy = DEFAULT_INGEST_RETRY
    client_factory: Callable[[], Any] | None = None  # () -> SocrataClient-like


def ingest_step_name(source: str) -> str:
    return f"ingest_{source}"


def _ingest(store: BronzeStore, src: SourceConfig, opts: PipelineOptions):
    def run(ctx: RunContext) -> int:
        if opts.fixtures_dir is not None:
            if src.name not in FIXTURE_FILES:
                raise PipelineError(f"No fixture file for source {src.name!r}")
            records: Iterable[dict] = json.loads(
                (Path(opts.fixtures_dir) / FIXTURE_FILES[src.name]).read_text())
            stats = None
        else:
            if opts.client_factory is None:
                raise PipelineError("No API client configured (use fixtures_dir offline)")
            client = opts.client_factory()
            since = None if opts.full_refresh else store.last_watermark(src.name)
            records = client.fetch(src, since=since, max_records=opts.max_records)
            stats = getattr(client, "stats", None)
        n = store.write(src.name, records, primary_key=src.primary_key,
                        incremental_column=src.incremental_column, run_id=ctx.run_id,
                        request_stats=stats)
        log.info("Ingested %d records for %s", n, src.name,
                 extra={"source": src.name, "records": n})
        return n
    return run


def _silver(store: BronzeStore, opts: PipelineOptions):
    def run(ctx: RunContext):
        from lakehouse.silver.registry import REGISTRY, Context

        steps = REGISTRY.run(store, ctx=Context(full_refresh=opts.full_refresh,
                                                dq_gate=opts.dq_gate))
        failed = [f"{s.name} ({s.reason})" for s in steps if s.status == "failed"]
        if failed:
            raise PipelineError(f"silver transform(s) failed: {'; '.join(failed)}")
        return steps
    return run


def _gold(store: BronzeStore):
    def run(ctx: RunContext):
        from lakehouse.gold.build import build_all

        return build_all(store.con)
    return run


def _gold_checks(store: BronzeStore):
    def run(ctx: RunContext):
        from lakehouse.quality.gold_suites import GOLD_SUITES
        from lakehouse.quality.suites import run_all

        suites = run_all(store.con, list(GOLD_SUITES))
        errors = [f"{s.table}: {r.name}" for s in suites for r in s.errors]
        if errors:
            raise PipelineError(f"gold checks failed: {'; '.join(errors)}")
        return suites
    return run


def build_pipeline(store: BronzeStore, opts: PipelineOptions) -> Dag:
    if not opts.sources:
        raise ValueError("No sources to ingest")
    dag = Dag("lakehouse")
    ingest = []
    for src in opts.sources.values():
        name = ingest_step_name(src.name)
        ingest.append(name)
        dag.add(Step(name, _ingest(store, src, opts),
                     retry=RetryPolicy() if opts.fixtures_dir is not None else opts.ingest_retry,
                     description=f"bronze.{src.name} from "
                     + ("fixtures" if opts.fixtures_dir is not None else "the Socrata API")))
    dag.add(Step("silver", _silver(store, opts), tuple(ingest),
                 description="reference seeds and every silver table"))
    if opts.gold:
        dag.add(Step("gold", _gold(store), ("silver",),
                     description="dimensions, facts and aggregates"))
        if opts.gold_checks:
            dag.add(Step("gold_checks", _gold_checks(store), ("gold",),
                         description="grain, keys and reconciliation (dq --gold)"))
    dag.validate()
    return dag


def run_pipeline(db: str | Path, opts: PipelineOptions, *,
                 select: Iterable[str] | None = None, with_upstream: bool = False,
                 fail_fast: bool = False, run_id: str | None = None,
                 sleep: Callable[[float], None] | None = None,
                 record: bool = True, trigger: str | None = None) -> DagRun:
    """Run the pipeline on ``db``; with ``record`` (default) the result is stored in
    ``ops.pipeline_runs`` / ``ops.pipeline_step_runs`` (see ``history``)."""
    store = BronzeStore(db)
    try:
        dag = build_pipeline(store, opts)
        kwargs: dict[str, Any] = {"select": select, "with_upstream": with_upstream,
                                  "fail_fast": fail_fast, "run_id": run_id}
        if sleep is not None:
            kwargs["sleep"] = sleep
        result = dag.run(**kwargs)
        if record:
            from lakehouse.orchestration.history import record_run

            params = {"sources": sorted(opts.sources),
                      "mode": "fixtures" if opts.fixtures_dir is not None else "api",
                      "full_refresh": opts.full_refresh, "dq_gate": opts.dq_gate,
                      "select": list(select) if select else None}
            try:
                record_run(store.con, result, trigger=trigger, params=params)
            except duckdb.Error:  # history must never turn a finished run into a crash
                log.exception("Could not record pipeline run %s", result.run_id)
        return result
    finally:
        store.close()


def describe(step: str, result: Any) -> str:
    """One-line summary of a successful step's result for the CLI."""
    if step.startswith("ingest_"):
        return f"{result} records"
    if step == "silver":
        counts = {k: sum(s.status == k for s in result) for k in ("ok", "skipped")}
        return f"{counts['ok']} transforms ok, {counts['skipped']} skipped"
    if step == "gold":
        skipped = f", {len(result.skipped)} skipped" if result.skipped else ""
        return f"{len(result.results)} builds{skipped}"
    if step == "gold_checks":
        ran = [r for s in result for r in s.results if not r.skipped]
        tables = sum(not s.skipped for s in result)
        return f"{sum(r.passed for r in ran)}/{len(ran)} checks passed on {tables} tables"
    return ""


def markdown_summary(run: DagRun, title: str = "Lakehouse pipeline") -> str:
    """A Markdown report of a run (for ``$GITHUB_STEP_SUMMARY``)."""
    icon = {"success": "✅", "failed": "❌", "skipped": "⏭️", "upstream_failed": "⛔",
            "not_run": "⏹️"}
    verdict = "succeeded" if run.ok else "**failed**"
    lines = [
        f"## {title}: {verdict}",
        "",
        f"Run `{run.run_id}`: {run.summary()} in {run.duration_s:.2f}s.",
        "",
        "| Step | Status | Attempts | Duration | Detail |",
        "|---|---|---|---|---|",
    ]
    for s in run.steps:
        if s.status == "success":
            detail = describe(s.name, s.result)
        else:
            detail = (s.error or "").replace("|", "\\|").replace("\n", " ")
        lines.append(f"| `{s.name}` | {icon.get(s.status, '')} {s.status} | {s.attempts} | "
                     f"{s.duration_s:.2f}s | {detail} |")
    return "\n".join(lines) + "\n"
