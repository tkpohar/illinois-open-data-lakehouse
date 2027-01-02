"""The final write-up (``docs/write-up.md``): its generated parts, and a link check.

The write-up is prose, but three parts of it would go stale as the project grows, so
they are generated and checked in CI (``lakehouse docs writeup --check``):

* ``numbers``: what the project consists of, counted from the code itself (sources,
  tables, columns, checks, KPIs, analyses, CLI commands, tests, CI jobs, milestones);
* ``next``: the roadmap items still open;
* ``docs``: every documentation page with its title, so none is left out of the map.

:func:`broken_links` finds relative links in the Markdown files of the repository that
point at a missing file or heading; the tests require there to be none.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_PATH = ROOT / "docs" / "write-up.md"
_BLOCK = re.compile(r"(<!-- generated:(\w+) -->\n).*?(<!-- /generated -->)", re.S)
_ITEM = re.compile(r"^- \[( |x)\] (\d+)\. (.+)$", re.M)
_PHASE = re.compile(r"^## (Phase \d+ — .+)$", re.M)


@dataclass(frozen=True)
class Milestone:
    number: int
    title: str
    done: bool
    phase: str


def milestones(path: Path = ROOT / "ROADMAP.md") -> list[Milestone]:
    """The roadmap items, in order, with the phase each belongs to."""
    text = path.read_text()
    phases = [(m.start(), m.group(1)) for m in _PHASE.finditer(text)]
    out = []
    for m in _ITEM.finditer(text):
        phase = next((name for start, name in reversed(phases) if start < m.start()), "")
        out.append(Milestone(int(m.group(2)), m.group(3), m.group(1) == "x", phase))
    return out


def _test_functions(root: Path) -> int:
    return sum(len(re.findall(r"^(?:    )?def test_", f.read_text(), re.M))
               for f in (root / "tests").glob("test_*.py"))


def _ci_jobs(root: Path) -> list[str]:
    jobs = []
    for wf in sorted((root / ".github" / "workflows").glob("*.yml")):
        jobs += list(yaml.safe_load(wf.read_text()).get("jobs", {}))
    return jobs


def _cli_commands() -> list[str]:
    import argparse

    from lakehouse.cli import build_parser

    parser = build_parser()
    (sub,) = [a for a in parser._actions if isinstance(a, argparse._SubParsersAction)]
    return sorted(sub.choices)


def facts(root: Path = ROOT) -> dict[str, int]:
    """What the project consists of, counted from the code."""
    from lakehouse import catalog, governance
    from lakehouse.analysis import NOTEBOOKS
    from lakehouse.config import load_sources
    from lakehouse.metrics import METRICS
    from lakehouse.quality.suites import all_suites
    from lakehouse.silver.registry import REGISTRY

    entries = catalog.collect()
    items = milestones(root / "ROADMAP.md")
    suites = all_suites()
    personal = sum(c == "personal" for fields in governance.SOURCE_FIELDS.values()
                   for c in fields.values())
    return {
        "milestones_done": sum(m.done for m in items),
        "milestones": len(items),
        "sources": len(load_sources()),
        "tables": sum(e.kind == "table" for e in entries),
        "views": sum(e.kind == "view" for e in entries),
        "columns": sum(len(e.columns) for e in entries),
        "gold_tables": sum(e.layer == "gold" for e in entries),
        "silver_transforms": len(REGISTRY.transforms),
        "expectations": sum(len(v) for v in suites.values()),
        "checked_tables": len(suites),
        "kpis": len(METRICS),
        "analyses": len(NOTEBOOKS),
        "cli_commands": len(_cli_commands()),
        "test_functions": _test_functions(root),
        "test_files": len(list((root / "tests").glob("test_*.py"))),
        "ci_jobs": len(_ci_jobs(root)),
        "doc_pages": len(list((root / "docs").rglob("*.md"))),
        "personal_fields_dropped": personal,
    }


def _numbers() -> str:
    f = facts()
    rows = [
        ("Roadmap", f"{f['milestones_done']} of {f['milestones']} milestones done"),
        ("Sources", f"{f['sources']} Socrata datasets (City of Chicago, City of Urbana)"),
        ("Tables", f"{f['tables']} tables and {f['views']} views with {f['columns']} "
                   f"columns, {f['gold_tables']} of them in the gold star schema"),
        ("Silver transforms", f"{f['silver_transforms']} steps in the transform registry"),
        ("Data-quality checks", f"{f['expectations']} expectations on "
                                f"{f['checked_tables']} tables, plus freshness and "
                                "volume anomaly checks"),
        ("KPIs", f"{f['kpis']} metrics, each defined once in the semantic layer"),
        ("Analyses", f"{f['analyses']} SQL notebooks, each also a report and a Jupyter "
                     "notebook"),
        ("CLI", f"{f['cli_commands']} `lakehouse` commands"),
        ("Tests", f"{f['test_functions']} test functions in {f['test_files']} files, all "
                  "offline"),
        ("CI", f"{f['ci_jobs']} GitHub Actions jobs, one of them the daily scheduled "
               "pipeline"),
        ("Documentation", f"{f['doc_pages']} pages under `docs/`"),
        ("Privacy", f"{f['personal_fields_dropped']} personal fields dropped before "
                    "storage"),
    ]
    return "\n".join(["| | |", "|---|---|", *(f"| **{k}** | {v} |" for k, v in rows)])


def _next() -> str:
    items = [m for m in milestones() if not m.done]
    if not items:
        return "Every roadmap item is done."
    return "\n".join(f"- {m.number}. {m.title} ({m.phase.split(' — ')[1]})" for m in items)


def _title(path: Path) -> str:
    match = re.search(r"^# (.+)$", path.read_text(), re.M)
    if not match:
        raise ValueError(f"{path} has no title")
    return match.group(1).strip()


def _docs() -> str:
    docs = ROOT / "docs"
    pages = sorted(p for p in docs.rglob("*.md") if p != DEFAULT_PATH)
    return "\n".join(f"- [{_title(p)}]({p.relative_to(docs).as_posix()})" for p in pages)


def render(text: str | None = None) -> str:
    """``docs/write-up.md`` with its generated parts brought up to date."""
    text = DEFAULT_PATH.read_text() if text is None else text
    blocks = {"numbers": _numbers, "next": _next, "docs": _docs}
    seen = []

    def block(match: re.Match) -> str:
        name = match.group(2)
        if name not in blocks:
            raise ValueError(f"docs/write-up.md: unknown generated block {name!r}")
        seen.append(name)
        return match.group(1) + blocks[name]() + "\n" + match.group(3)

    text = _BLOCK.sub(block, text)
    missing = sorted(set(blocks) - set(seen))
    if missing:
        raise ValueError(f"docs/write-up.md has no generated block for {missing}")
    return text


def write(path: Path | str = DEFAULT_PATH) -> Path:
    path = Path(path)
    path.write_text(render(path.read_text()))
    return path


def check(path: Path | str = DEFAULT_PATH) -> bool:
    path = Path(path)
    return path.exists() and path.read_text() == render(path.read_text())


# --- links ------------------------------------------------------------------------------

_LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
_FENCE = re.compile(r"```.*?```", re.S)


def slug(heading: str) -> str:
    """GitHub's anchor for a Markdown heading."""
    text = heading.strip().lower().replace("`", "")
    return re.sub(r"[^\w\- ]", "", text).replace(" ", "-")


def anchors(path: Path) -> set[str]:
    seen: dict[str, int] = {}
    out = set()
    for heading in re.findall(r"^#{1,6} (.+)$", _FENCE.sub("", path.read_text()), re.M):
        s = slug(heading)
        n = seen.get(s, 0)
        out.add(s if n == 0 else f"{s}-{n}")
        seen[s] = n + 1
    return out


def markdown_files(root: Path = ROOT) -> list[Path]:
    return sorted([*root.glob("*.md"), *(root / "docs").rglob("*.md"),
                   *(root / "notebooks").glob("*.md")])


def broken_links(files: list[Path] | None = None) -> list[str]:
    """Relative links whose file or ``#heading`` does not exist, as ``file: target``."""
    out = []
    for f in files if files is not None else markdown_files():
        for target in _LINK.findall(_FENCE.sub("", f.read_text())):
            if re.match(r"[a-z][a-z0-9+.-]*:", target):
                continue  # https:, mailto:, ...
            path, _, anchor = target.partition("#")
            dest = (f.parent / path).resolve() if path else f.resolve()
            if not dest.exists():
                out.append(f"{f.relative_to(ROOT) if f.is_relative_to(ROOT) else f}: {target}")
            elif anchor and dest.suffix == ".md" and anchor not in anchors(dest):
                out.append(f"{f.relative_to(ROOT) if f.is_relative_to(ROOT) else f}: {target}")
    return out
