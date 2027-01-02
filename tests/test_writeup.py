"""The final write-up (Milestone 60): generated parts, facts that match the code, and
no broken links anywhere in the repository's Markdown."""

import re
from pathlib import Path

import pytest
import yaml

from lakehouse import cli, writeup

ROOT = Path(__file__).resolve().parents[1]
DOC = (ROOT / "docs" / "write-up.md").read_text()


@pytest.fixture(scope="module")
def facts():
    return writeup.facts()


def test_write_up_is_up_to_date():
    assert writeup.check(), "docs/write-up.md is stale: run `lakehouse docs writeup`"


def test_docs_command(tmp_path):
    out = tmp_path / "write-up.md"
    out.write_text(re.sub(r"(<!-- generated:numbers -->\n).*?(<!-- /generated -->)",
                          r"\1\2", DOC, flags=re.S))
    assert cli.main(["docs", "writeup", "--out", str(out), "--check"]) == 1
    assert cli.main(["docs", "writeup", "--out", str(out)]) == 0
    assert out.read_text() == DOC
    assert cli.main(["docs", "writeup", "--out", str(out), "--check"]) == 0


def test_render_requires_every_block():
    with pytest.raises(ValueError, match="no generated block"):
        writeup.render("# Write-up\n")
    with pytest.raises(ValueError, match="unknown generated block"):
        writeup.render(DOC + "\n<!-- generated:nope -->\n<!-- /generated -->\n")


# --- facts ------------------------------------------------------------------------------


def test_milestones_match_the_roadmap():
    items = writeup.milestones()
    assert [m.number for m in items] == list(range(1, len(items) + 1))
    text = (ROOT / "ROADMAP.md").read_text()
    assert sum(m.done for m in items) == text.count("- [x] ")
    assert sum(not m.done for m in items) == text.count("- [ ] ")
    by_number = {m.number: m for m in items}
    assert by_number[60].done and by_number[60].phase.startswith("Phase 6")
    assert by_number[1].phase.startswith("Phase 1")


def test_every_milestone_done_is_in_the_changelog():
    changelog = (ROOT / "CHANGELOG.md").read_text()
    logged = {int(n) for n in re.findall(r"^## .* Milestone (\d+):", changelog, re.M)}
    done = {m.number for m in writeup.milestones() if m.done}
    assert done <= logged, sorted(done - logged)


def test_facts_are_counted_from_the_code(facts):
    from lakehouse.analysis import NOTEBOOKS
    from lakehouse.config import load_sources
    from lakehouse.metrics import METRICS

    assert facts["sources"] == len(load_sources()) == 4
    assert facts["kpis"] == len(METRICS)
    assert facts["analyses"] == len(NOTEBOOKS)
    assert facts["tables"] + facts["views"] >= 38 and facts["columns"] >= 400
    assert facts["personal_fields_dropped"] == 8
    assert facts["test_files"] == len(list((ROOT / "tests").glob("test_*.py")))
    assert facts["doc_pages"] == len(list((ROOT / "docs").rglob("*.md")))
    jobs = [j for wf in (ROOT / ".github" / "workflows").glob("*.yml")
            for j in yaml.safe_load(wf.read_text())["jobs"]]
    assert facts["ci_jobs"] == len(jobs)


def test_numbers_appear_in_the_write_up(facts):
    block = DOC.split("<!-- generated:numbers -->", 1)[1].split("<!-- /generated -->")[0]
    assert f"{facts['milestones_done']} of {facts['milestones']} milestones done" in block
    assert f"{facts['expectations']} expectations on {facts['checked_tables']} tables" \
        in block
    assert f"{facts['test_functions']} test functions" in block


def test_next_lists_the_open_roadmap_items():
    block = DOC.split("<!-- generated:next -->", 1)[1].split("<!-- /generated -->")[0]
    for m in writeup.milestones():
        assert (f"- {m.number}. {m.title}" in block) is (not m.done)


def test_documentation_map_lists_every_page():
    block = DOC.split("<!-- generated:docs -->", 1)[1].split("<!-- /generated -->")[0]
    linked = set(re.findall(r"\]\(([^)]+)\)", block))
    pages = {p.relative_to(ROOT / "docs").as_posix() for p in (ROOT / "docs").rglob("*.md")}
    assert linked == pages - {"write-up.md"}


def test_every_cli_command_named_in_the_write_up_exists():
    commands = set(writeup._cli_commands())
    for name in re.findall(r"`lakehouse ([a-z]+)", DOC):
        assert name in commands, name


def test_findings_do_not_claim_live_results():
    assert "sample fixtures" in DOC and "not in this repository" in DOC


def test_readme_points_to_the_write_up():
    assert "(docs/write-up.md)" in (ROOT / "README.md").read_text()


def test_ci_checks_the_write_up():
    wf = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text())
    assert "lakehouse docs writeup --check" in [
        s.get("run", "") for s in wf["jobs"]["test"]["steps"]]


# --- links ------------------------------------------------------------------------------


def test_no_broken_links_in_the_repository():
    assert writeup.broken_links() == []


@pytest.mark.parametrize("heading, slug", [
    ("How this page is built", "how-this-page-is-built"),
    ("`silver.crimes`", "silvercrimes"),
    ("Silver: `silver.service_requests` (311)", "silver-silverservice_requests-311"),
    ("ADR-0001: DuckDB (not Postgres)", "adr-0001-duckdb-not-postgres"),
    ("Final write-up: architecture, findings and lessons learned",
     "final-write-up-architecture-findings-and-lessons-learned"),
])
def test_slug_matches_github(heading, slug):
    assert writeup.slug(heading) == slug


def test_broken_links_are_found(tmp_path):
    (tmp_path / "other.md").write_text("# Other\n\n## A section\n")
    page = tmp_path / "page.md"
    page.write_text(
        "# Page\n\n## Here\n\n"
        "[ok](other.md) [ok](other.md#a-section) [ok](#here) [web](https://example.com)\n"
        "[bad](missing.md) [bad](other.md#nope) [bad](#nowhere)\n"
        "```\n[in code](ignored.md)\n```\n")
    assert writeup.broken_links([page]) == [
        f"{page}: missing.md", f"{page}: other.md#nope", f"{page}: #nowhere"]


def test_repeated_headings_get_numbered_anchors(tmp_path):
    page = tmp_path / "p.md"
    page.write_text("# T\n\n## Tests\n\n## Tests\n\n```\n## Not a heading\n```\n")
    assert writeup.anchors(page) == {"t", "tests", "tests-1"}
