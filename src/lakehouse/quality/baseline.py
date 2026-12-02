"""Data-quality baselines: the expected non-passing results for a known dataset.

On fixture data the expected findings are known exactly (e.g. the deliberate negative
taxi fare). A baseline records them as ``{"<table>": {"<check>": "warn"|"fail"}}``.
``compare`` then reports

- **new** findings: a check that is not passing now but is absent from the baseline,
  or whose status got worse; these fail CI, so a code change cannot quietly add a
  warning or error on known data;
- **resolved** findings: baseline entries that now pass (or improved); these also fail
  CI, so the baseline cannot silently go stale. Regenerate it deliberately with
  ``lakehouse dq --write-baseline``.

Skipped checks are ignored. See ``docs/ci-data-quality.md``.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

from lakehouse.quality.suites import SuiteResult

RANK = {"pass": 0, "skipped": 0, "warn": 1, "fail": 2}


@dataclass
class BaselineDiff:
    new: list[tuple[str, str, str, str]] = field(default_factory=list)  # table, check, was, now
    resolved: list[tuple[str, str, str, str]] = field(default_factory=list)

    @property
    def clean(self) -> bool:
        return not self.new and not self.resolved


def snapshot(suites: Iterable[SuiteResult]) -> dict[str, dict[str, str]]:
    """Non-passing (warn/fail) results, keyed by table and check name."""
    out: dict[str, dict[str, str]] = {}
    for s in suites:
        for r in s.results:
            if r.status in ("warn", "fail"):
                out.setdefault(s.table, {})[r.name] = r.status
    return {t: dict(sorted(c.items())) for t, c in sorted(out.items())}


def load(path: Path | str) -> dict[str, dict[str, str]]:
    data = json.loads(Path(path).read_text())
    for table, checks in data.items():
        for check, status in checks.items():
            if status not in ("warn", "fail"):
                raise ValueError(f"baseline {table} {check}: status must be warn or fail")
    return data


def save(path: Path | str, suites: Iterable[SuiteResult]) -> dict[str, dict[str, str]]:
    snap = snapshot(suites)
    Path(path).write_text(json.dumps(snap, indent=2) + "\n")
    return snap


def compare(suites: Iterable[SuiteResult], baseline: dict[str, dict[str, str]]) -> BaselineDiff:
    current = snapshot(suites)
    diff = BaselineDiff()
    keys = {(t, c) for t, cs in current.items() for c in cs}
    keys |= {(t, c) for t, cs in baseline.items() for c in cs}
    for table, check in sorted(keys):
        now = current.get(table, {}).get(check, "pass")
        was = baseline.get(table, {}).get(check, "pass")
        if RANK[now] > RANK[was]:
            diff.new.append((table, check, was, now))
        elif RANK[now] < RANK[was]:
            diff.resolved.append((table, check, was, now))
    return diff
