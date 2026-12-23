"""docs/runbook.md must stay in sync with the code it describes.

Commands in it are parsed by tests/test_doc_commands.py and links are checked by
tests/test_docs.py; this checks the content that would otherwise drift silently.
"""

import re
from pathlib import Path

import pytest

from lakehouse.alerts import KINDS
from lakehouse.cli import build_parser
from lakehouse.config import load_sources
from lakehouse.orchestration.dag import STATUSES
from lakehouse.orchestration.pipeline import PipelineOptions, build_pipeline, ingest_step_name
from lakehouse.storage.bronze import BronzeStore

ROOT = Path(__file__).resolve().parents[1]
RUNBOOK = ROOT / "docs" / "runbook.md"
TEXT = RUNBOOK.read_text()


def _anchor(heading: str) -> str:
    slug = re.sub(r"[^\w\- ]", "", heading.strip().lower())
    return slug.replace(" ", "-")


@pytest.fixture(scope="module")
def pipeline_steps(tmp_path_factory):
    store = BronzeStore(tmp_path_factory.mktemp("rb") / "lh.duckdb")
    try:
        dag = build_pipeline(store, PipelineOptions(
            sources=load_sources(), fixtures_dir=ROOT / "tests" / "fixtures"))
        return dag.plan()
    finally:
        store.close()


def test_every_pipeline_step_is_described(pipeline_steps):
    ingest = {ingest_step_name(s) for s in load_sources()}
    assert ingest <= set(pipeline_steps)
    assert "`ingest_<source>`" in TEXT or "ingest_<source>" in TEXT
    for step in set(pipeline_steps) - ingest:
        assert re.search(rf"\b{step}\b", TEXT), f"step {step} missing from the runbook"


def test_every_step_status_has_an_action():
    rows = dict(re.findall(r"^\| `(\w+)` \| (.+)$", TEXT, re.M))
    assert set(STATUSES) <= set(rows), set(STATUSES) - set(rows)


def test_every_alert_kind_is_in_the_quick_reference():
    quick = TEXT.split("## Quick reference", 1)[1].split("\n## ", 1)[0]
    for kind in KINDS:
        assert f"Alert `{kind}`" in quick, kind


def test_quick_reference_anchors_point_at_sections():
    anchors = {_anchor(h) for h in re.findall(r"^#{2,3} (.+)$", TEXT, re.M)}
    links = re.findall(r"\]\(#([\w\-]+)\)", TEXT)
    assert links
    missing = sorted(set(links) - anchors)
    assert not missing, f"runbook links to missing sections: {missing}"


def test_quick_reference_first_commands_parse():
    quick = TEXT.split("## Quick reference", 1)[1].split("\n## ", 1)[0]
    cmds = re.findall(r"`(lakehouse [^`]+)`", quick)
    assert len(cmds) >= 8
    for cmd in cmds:
        argv = cmd.split()[1:]
        argv = ["2026-11-01" if a == ".." else a for a in argv]
        argv = ["chicago_crimes" if a == "SOURCE" else a for a in argv]
        try:
            build_parser().parse_args(argv)
        except SystemExit:
            pytest.fail(f"`{cmd}` does not parse")


def test_runbook_is_linked_from_the_readme_and_the_playbook():
    assert "docs/runbook.md" in (ROOT / "README.md").read_text()
    assert "runbook.md" in (ROOT / "docs" / "dq-playbook.md").read_text()
