"""A small DAG model for pipeline steps: dependencies, retries and run results.

A ``Dag`` holds named ``Step``s. Each step is a callable ``fn(ctx: RunContext)`` with
the names of the steps it ``depends_on`` and a ``RetryPolicy``. ``plan()`` orders a
selection of steps so every step comes after its dependencies (Kahn's algorithm,
alphabetical among steps ready at the same time, so plans are deterministic), and
``run()`` executes that plan:

==================  =============================================================
status              meaning
==================  =============================================================
``success``         the step returned (possibly after retries)
``failed``          it raised on its last allowed attempt
``skipped``         its input does not exist yet (``MissingInputError``), or an
                    upstream step was skipped; never retried
``upstream_failed`` a step it depends on failed, so it did not run
``not_run``         ``fail_fast`` stopped the run before reaching it
==================  =============================================================

Independent branches keep running when one fails (unless ``fail_fast``). Retries wait
``delay_s * backoff ** (attempt - 1)`` seconds, capped at ``max_delay_s``; only the
exception types in ``retry_on`` are retried. ``sleep`` and ``clock`` are injectable so
tests run instantly. See ``docs/orchestration.md``.

The silver transform registry (``lakehouse.silver.registry``) is the same idea within
one layer; this DAG strings whole layers (ingest, silver, gold, checks) together.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from lakehouse.logging_setup import new_run_id, run_context
from lakehouse.silver.typing import MissingInputError

log = logging.getLogger(__name__)

STATUSES = ("success", "failed", "skipped", "upstream_failed", "not_run")


class DagError(ValueError):
    """The DAG definition is invalid (unknown dependency, duplicate step)."""


class CycleError(DagError):
    """The dependency graph has a cycle."""


@dataclass(frozen=True)
class RetryPolicy:
    """How often a step may run and how long to wait in between.

    ``max_attempts=1`` (the default) means no retries. ``retry_on`` lists the exception
    types worth retrying (e.g. network errors); anything else fails at once.
    ``MissingInputError`` is never retried: the input will not appear by waiting.
    """

    max_attempts: int = 1
    delay_s: float = 0.0
    backoff: float = 2.0
    max_delay_s: float = 300.0
    retry_on: tuple[type[BaseException], ...] = (Exception,)

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.delay_s < 0 or self.max_delay_s < 0:
            raise ValueError("delays must be >= 0")
        if self.backoff < 1:
            raise ValueError("backoff must be >= 1")

    def delay(self, attempt: int) -> float:
        """Seconds to wait after failed attempt number ``attempt`` (1-based)."""
        return min(self.delay_s * self.backoff ** (attempt - 1), self.max_delay_s)

    def should_retry(self, exc: BaseException, attempt: int) -> bool:
        return (
            attempt < self.max_attempts
            and not isinstance(exc, MissingInputError)
            and isinstance(exc, self.retry_on)
        )


NO_RETRY = RetryPolicy()


@dataclass
class RunContext:
    """Passed to every step: the run id, shared parameters and upstream results."""

    run_id: str
    params: dict[str, Any] = field(default_factory=dict)
    results: dict[str, Any] = field(default_factory=dict)  # step name -> return value

    def result_of(self, step: str) -> Any:
        if step not in self.results:
            raise KeyError(f"No result for step {step!r} (did it run successfully?)")
        return self.results[step]


@dataclass(frozen=True)
class Step:
    name: str
    fn: Callable[[RunContext], Any]
    depends_on: tuple[str, ...] = ()
    retry: RetryPolicy = NO_RETRY
    description: str = ""


@dataclass
class StepRun:
    name: str
    status: str
    attempts: int = 0
    duration_s: float = 0.0
    started_at: datetime | None = None
    finished_at: datetime | None = None
    result: Any = None
    error: str | None = None  # last error (or skip reason)
    attempt_errors: list[str] = field(default_factory=list)  # one per failed attempt

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name, "status": self.status, "attempts": self.attempts,
            "duration_s": self.duration_s,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "error": self.error, "attempt_errors": self.attempt_errors,
        }


@dataclass
class DagRun:
    run_id: str
    steps: list[StepRun]
    duration_s: float = 0.0
    pipeline: str = ""
    started_at: datetime | None = None  # UTC, naive
    finished_at: datetime | None = None

    @property
    def ok(self) -> bool:
        """No step failed (skips are fine: like ``lakehouse silver``, missing inputs are
        not errors)."""
        return not any(s.status in ("failed", "upstream_failed", "not_run")
                       for s in self.steps)

    def __getitem__(self, name: str) -> StepRun:
        for s in self.steps:
            if s.name == name:
                return s
        raise KeyError(name)

    def by_status(self, status: str) -> list[str]:
        return [s.name for s in self.steps if s.status == status]

    def summary(self) -> str:
        counts = {st: len(self.by_status(st)) for st in STATUSES}
        return ", ".join(f"{n} {st}" for st, n in counts.items() if n) or "no steps"


@dataclass
class Dag:
    name: str = "pipeline"
    steps: dict[str, Step] = field(default_factory=dict)

    # ------------------------------------------------------------------ building

    def add(self, step: Step) -> Step:
        if step.name in self.steps:
            raise DagError(f"Step {step.name!r} is already defined")
        self.steps[step.name] = step
        return step

    def step(self, name: str | None = None, depends_on: Iterable[str] = (),
             retry: RetryPolicy = NO_RETRY, description: str = ""):
        """Decorator: ``@dag.step(depends_on=["ingest"])`` adds the function as a step."""
        def wrap(fn: Callable[[RunContext], Any]) -> Callable[[RunContext], Any]:
            self.add(Step(name or fn.__name__, fn, tuple(depends_on), retry,
                          description or (fn.__doc__ or "").strip().split("\n")[0]))
            return fn
        return wrap

    def validate(self) -> None:
        for s in self.steps.values():
            unknown = [d for d in s.depends_on if d not in self.steps]
            if unknown:
                raise DagError(f"{s.name} depends on unknown step(s): {unknown}")
            if s.name in s.depends_on:
                raise CycleError(f"{s.name} depends on itself")
        self.plan()

    # ------------------------------------------------------------------ graph queries

    def upstream(self, names: Iterable[str]) -> set[str]:
        out, frontier = set(names), list(names)
        while frontier:
            for dep in self.steps[frontier.pop()].depends_on:
                if dep not in out:
                    out.add(dep)
                    frontier.append(dep)
        return out

    def downstream(self, names: Iterable[str]) -> set[str]:
        out, frontier = set(names), list(names)
        while frontier:
            current = frontier.pop()
            for s in self.steps.values():
                if current in s.depends_on and s.name not in out:
                    out.add(s.name)
                    frontier.append(s.name)
        return out

    def plan(self, select: Iterable[str] | None = None, with_upstream: bool = False,
             with_downstream: bool = False) -> list[str]:
        """Step names to run, dependencies first. Selecting a step runs only that step
        unless ``with_upstream`` / ``with_downstream`` widen the selection."""
        return [n for level in self.levels(select, with_upstream, with_downstream)
                for n in level]

    def levels(self, select: Iterable[str] | None = None, with_upstream: bool = False,
               with_downstream: bool = False) -> list[list[str]]:
        """The plan in generations: steps in one generation only depend on earlier ones,
        so they could run in parallel."""
        chosen = self._select(select, with_upstream, with_downstream)
        indegree = {n: sum(d in chosen for d in self.steps[n].depends_on) for n in chosen}
        level = sorted(n for n, d in indegree.items() if d == 0)
        out, seen = [], 0
        while level:
            out.append(level)
            seen += len(level)
            nxt = []
            for n in sorted(chosen):
                hits = sum(d in level for d in self.steps[n].depends_on)
                if hits:
                    indegree[n] -= hits
                    if indegree[n] == 0:
                        nxt.append(n)
            level = sorted(nxt)
        if seen != len(chosen):
            done = {n for lvl in out for n in lvl}
            raise CycleError(f"Dependency cycle among: {sorted(chosen - done)}")
        return out

    def _select(self, select, with_upstream, with_downstream) -> set[str]:
        if select is None:
            return set(self.steps)
        chosen = set(select)
        unknown = sorted(chosen - set(self.steps))
        if unknown:
            raise DagError(f"Unknown step(s): {unknown}. Known: {sorted(self.steps)}")
        if with_upstream:
            chosen = self.upstream(chosen)
        if with_downstream:
            chosen = self.downstream(chosen)
        return chosen

    def to_mermaid(self) -> str:
        """The DAG as a Mermaid flowchart (left to right)."""
        lines = ["flowchart LR"]
        for name in self.plan():
            lines.append(f'    {name}["{name}"]')
        for name in self.plan():
            for dep in self.steps[name].depends_on:
                lines.append(f"    {dep} --> {name}")
        return "\n".join(lines)

    # ------------------------------------------------------------------ running

    def run(
        self,
        select: Iterable[str] | None = None,
        *,
        params: dict[str, Any] | None = None,
        run_id: str | None = None,
        with_upstream: bool = False,
        with_downstream: bool = False,
        fail_fast: bool = False,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> DagRun:
        self.validate()
        order = self.plan(select, with_upstream, with_downstream)
        run_id = run_id or new_run_id()
        ctx = RunContext(run_id, dict(params or {}))
        runs: dict[str, StepRun] = {}
        stop = False
        t_run = clock()
        started_at = datetime.now(timezone.utc).replace(tzinfo=None)
        with run_context(run_id):
            log.info("Pipeline %s: %d steps", self.name, len(order),
                     extra={"pipeline": self.name, "steps": order})
            for name in order:
                if stop:
                    runs[name] = StepRun(name, "not_run", error="stopped by fail_fast")
                    continue
                runs[name] = self._run_step(self.steps[name], runs, ctx, sleep, clock)
                if fail_fast and runs[name].status == "failed":
                    stop = True
            result = DagRun(run_id, [runs[n] for n in order], round(clock() - t_run, 3),
                            pipeline=self.name, started_at=started_at,
                            finished_at=datetime.now(timezone.utc).replace(tzinfo=None))
            log.info("Pipeline %s finished: %s", self.name, result.summary(),
                     extra={"pipeline": self.name, "ok": result.ok})
        return result

    def _run_step(self, step: Step, runs: dict[str, StepRun], ctx: RunContext,
                  sleep: Callable[[float], None], clock: Callable[[], float]) -> StepRun:
        deps = [d for d in step.depends_on if d in runs]
        failed = [d for d in deps if runs[d].status in ("failed", "upstream_failed",
                                                         "not_run")]
        if failed:
            log.info("Step %s not run: upstream failed (%s)", step.name, failed,
                     extra={"step": step.name})
            return StepRun(step.name, "upstream_failed",
                           error=f"upstream failed: {', '.join(failed)}")
        skipped = [d for d in deps if runs[d].status == "skipped"]
        if skipped:
            return StepRun(step.name, "skipped", error=f"upstream skipped: {', '.join(skipped)}")

        out = StepRun(step.name, "failed", started_at=datetime.now(timezone.utc))
        t0 = clock()
        while True:
            out.attempts += 1
            try:
                out.result = step.fn(ctx)
                out.status, out.error = "success", None
                ctx.results[step.name] = out.result
                break
            except MissingInputError as exc:
                out.status, out.error = "skipped", str(exc)
                break
            except Exception as exc:  # noqa: BLE001 - recorded on the step
                message = f"{type(exc).__name__}: {exc}"
                out.attempt_errors.append(message)
                out.error = message
                if not step.retry.should_retry(exc, out.attempts):
                    log.error("Step %s failed after %d attempt(s): %s", step.name,
                              out.attempts, message,
                              extra={"step": step.name, "attempts": out.attempts})
                    break
                wait = step.retry.delay(out.attempts)
                log.warning("Step %s attempt %d failed (%s); retrying in %.1fs",
                            step.name, out.attempts, message, wait,
                            extra={"step": step.name, "attempt": out.attempts})
                sleep(wait)
        out.duration_s = round(clock() - t0, 3)
        out.finished_at = datetime.now(timezone.utc)
        log.info("Step %s: %s", step.name, out.status,
                 extra={"step": step.name, "status": out.status, "attempts": out.attempts,
                        "duration_s": out.duration_s})
        return out
