"""Static HTML dashboard (Milestone 55): the chart helpers, the page on the fixture
pipeline, an empty database, the status tiles and the CLI."""

import re
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser

import duckdb
import pytest

from lakehouse import cli, dashboard
from lakehouse.analysis import NOTEBOOKS
from lakehouse.analysis import notebook as nbk
from lakehouse.orchestration.dag import DagRun, StepRun
from lakehouse.orchestration.history import record_run
from lakehouse.quality import results as qr

NOW = datetime(2026, 12, 28, 4, 0, tzinfo=timezone.utc)
VOID = {"meta", "br", "img", "input", "link", "hr", "path", "line", "rect", "circle",
        "polyline"}
EVIL = '<script>alert("x")</script>'


class TagChecker(HTMLParser):
    """Non-void tags must balance; collects tags and attributes."""

    def __init__(self):
        super().__init__()
        self.stack, self.errors, self.tags, self.attrs = [], [], [], []

    def handle_starttag(self, tag, attrs):
        self.tags.append(tag)
        self.attrs += attrs
        if tag not in VOID:
            self.stack.append(tag)

    def handle_startendtag(self, tag, attrs):
        self.tags.append(tag)
        self.attrs += attrs

    def handle_endtag(self, tag):
        if tag in VOID and (not self.stack or self.stack[-1] != tag):
            return
        if not self.stack or self.stack[-1] != tag:
            self.errors.append(f"unexpected </{tag}>, open: {self.stack[-3:]}")
        else:
            self.stack.pop()


def parse(html: str) -> TagChecker:
    p = TagChecker()
    p.feed(html)
    p.close()
    assert p.errors == [] and p.stack == []
    return p


@pytest.fixture(scope="module")
def fixture_db(tmp_path_factory):
    db = str(tmp_path_factory.mktemp("dash") / "lakehouse.duckdb")
    assert cli.main(["run", "--fixtures", "--db", db, "--no-alerts"]) == 0
    return db


@pytest.fixture(scope="module")
def page(fixture_db):
    con = duckdb.connect(fixture_db, read_only=True)
    try:
        yield dashboard.build(con, now=NOW)
    finally:
        con.close()


# --- helpers ----------------------------------------------------------------------------


@pytest.mark.parametrize("vmax, integer, expected", [
    (3, True, [0, 1, 2, 3]),
    (5, True, [0, 1, 2, 3, 4, 5]),
    (7, True, [0, 2, 4, 6, 8]),
    (0.4, True, [0, 1]),
    (1234, True, [0, 500, 1000, 1500]),
    (25, False, [0, 5, 10, 15, 20, 25]),
    (0.4, False, [0, 0.1, 0.2, 0.3, 0.4]),
    (12, False, [0, 2.5, 5, 7.5, 10, 12.5]),
    (0, True, [0, 1]),
])
def test_ticks_are_round_and_cover_the_maximum(vmax, integer, expected):
    marks = dashboard.ticks(vmax, integer=integer)
    assert marks == pytest.approx(expected)
    assert marks[0] == 0 and marks[-1] >= vmax and len(marks) <= 6


def test_fmt_and_plural():
    assert dashboard.fmt(None) == "—"
    assert dashboard.fmt(12345) == "12,345"
    assert dashboard.fmt(2.345) == "2.3" and dashboard.fmt(2.345, 2) == "2.35"
    assert dashboard.fmt(True) == "yes"
    assert dashboard.fmt(EVIL) == "&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;"
    assert dashboard.plural(1, "day") == "1 day" and dashboard.plural(2, "day") == "2 days"


def test_column_chart_scales_bars_and_marks_partial_months():
    svg = dashboard.column_chart([("2026-01", 40.0, True), ("2026-02", 20.0, True),
                                  ("2026-03", 10.0, False), ("2026-04", 0.0, True)], "x")
    parse(svg)
    paths = re.findall(r'<path class="(\w+)" d="M[\d.]+,([\d.]+)V([\d.]+)', svg)
    assert [c for c, *_ in paths] == ["s1", "s1", "partial"]  # the zero month is a hairline
    heights = [float(base) - float(top) + 4 for _, base, top in paths]  # + the rounded end
    assert heights[0] == pytest.approx(2 * heights[1]) == pytest.approx(4 * heights[2])
    assert "2026-03: 10.0 crimes (partial month)" in svg
    # ticks 0..40 in steps of 10
    assert re.findall(r'text-anchor="end">([\d,]+)<', svg) == ["0", "10", "20", "30", "40"]
    assert dashboard.column_chart([], "x") == '<p class="muted">No data yet.</p>'


def test_column_chart_labels_at_most_about_twelve_months():
    points = [(f"m{i:02d}", 1.0, True) for i in range(36)]
    svg = dashboard.column_chart(points, "x")
    assert len(re.findall(r'text-anchor="middle">m\d\d<', svg)) == 12


def test_bars_never_exceed_24px():
    svg = dashboard.column_chart([("a", 1.0, True)], "x", width=2000)
    # path: M left,base ... H right-4 Q right,top ...; the band is far wider than 24px
    left = float(re.search(r'<path class="s1" d="M([\d.]+),', svg).group(1))
    right = float(re.search(r"H([\d.]+)Q", svg).group(1)) + 4
    assert right - left == pytest.approx(24)


def test_heatmap_bins_and_skips_days_without_data():
    rows = [{"hour": h, "mon": float(h), "tue": 0.0, "wed": None, "thu": None, "fri": None,
             "sat": None, "sun": None} for h in range(24)]
    svg = dashboard.heatmap(rows, "x")
    parse(svg)
    classes = re.findall(r'<rect class="(\w+)"', svg)
    assert len(classes) == 48  # wed-sun have no data: no cells
    assert classes.count("zero") == 24 + 1  # every Tuesday cell and Monday 00:00
    assert "q6" in classes and "Mon 23:00: 23.0 trips per day" in svg
    assert dashboard._bin(0, 10) == "zero" and dashboard._bin(10, 10) == "q6"
    assert dashboard._bin(1, 10) == "q0" and dashboard._bin(5, 0) == "zero"
    assert dashboard.heatmap([], "x") == '<p class="muted">No data yet.</p>'


def test_line_chart_has_a_hover_target_per_point():
    svg = dashboard.line_chart([0, 1, 2], [("A", "line1", [10.0, 20.0, None]),
                                           ("B", "line2", [5.0, 5.0, 5.0])], "x")
    parse(svg)
    assert svg.count("<polyline") == 2 and svg.count('class="hit"') == 6
    assert "A, 01:00: 20.0% of the day's trips" in svg
    assert ">20%<" in svg and ">0%<" in svg


def test_paired_bars_print_every_value_and_clamp():
    svg = dashboard.paired_bars([("Dept " + EVIL, 50.0, 120.0), ("Empty", None, 0.0)],
                                ("a", "b"), "x")
    parse(svg)
    assert "<script" not in svg
    assert svg.count('class="s1"') == 1 and svg.count('class="s2"') == 1  # 0% draws nothing
    assert ">50.0%<" in svg and ">120.0%<" in svg and ">no data<" in svg
    widths = [float(w) for w in re.findall(r'<path class="s\d" d="M260,[\d.]+H([\d.]+)', svg)]
    assert widths[1] <= 260 + 664  # clamped to the 100% line


def test_table_escapes_and_aligns_numbers():
    html = dashboard.table([{"a": EVIL, "b": 3}], [("a", "A"), ("b", "B")])
    parse(html)
    assert "<script" not in html and '<td class="num">3</td>' in html
    assert dashboard.table([], [("a", "A")]) == ""


# --- the page ---------------------------------------------------------------------------


def test_page_is_self_contained_html(page):
    html, _ = page
    checker = parse(html)
    assert html.startswith("<!doctype html>")
    assert "script" not in checker.tags
    for name, value in checker.attrs:  # nothing loads from elsewhere
        assert name not in {"src", "href"} or not str(value).startswith(("http", "//"))
    assert "@import" not in html and "url(" not in html
    assert "prefers-color-scheme:dark" in html
    assert "Generated 2026-12-28 04:00 UTC" in html


def test_page_figures_match_the_notebooks(page, fixture_db):
    html, sections = page
    con = duckdb.connect(fixture_db, read_only=True)
    try:
        for name, section in sections.items():
            assert section.missing is None, name
            expected = nbk.execute(NOTEBOOKS[name], con, dashboard.PARAMS[name])
            for cell, result in expected.results.items():
                assert section.run[cell].as_dicts() == result.as_dicts(), (name, cell)
    finally:
        con.close()
    crimes = sections["crime-trends"].run["coverage"].as_dicts()[0]["crimes"]
    assert re.search(rf"Crimes</span><b>{crimes:,}</b>", html)
    monthly = sections["crime-trends"].run["monthly"].as_dicts()
    assert html.count("crimes (partial month)") + html.count(" crimes</title>") == len(monthly)
    depts = sections["311-response"].run["departments"].as_dicts()
    for d in depts[:dashboard.TOP_DEPARTMENTS]:
        assert dashboard.fmt(d["department"]) in html
    # the fixture's crime and 311 data share no days
    assert "share no days yet" in html


def test_page_shows_the_pipeline_run_and_checks(fixture_db, tmp_path):
    db = tmp_path / "copy.duckdb"
    db.write_bytes(open(fixture_db, "rb").read())
    con = duckdb.connect(str(db))
    try:
        html, _ = dashboard.build(con, now=NOW)
        assert "succeeded" in html and "Last pipeline run" in html
        assert "none recorded" in html  # the fixture run records no checks

        def row(status, name):
            return qr.ResultRow("expectation", "silver.crimes", name, status, 1.0, {})

        qr.record(con, [row("pass", "a"), row("warn", "b")])
        html, _ = dashboard.build(con, now=NOW)
        assert "1 warning" in html and "st-warning" in html and "1 of 2 passing" in html
        qr.record(con, [row("fail", "a"), row("warn", "b")])
        html, _ = dashboard.build(con, now=NOW)
        assert "1 failing" in html and "st-critical" in html and "0 of 2 passing" in html

        # newer than the fixture run, which was recorded at the real current time
        t0 = (datetime.now(timezone.utc) + timedelta(days=1)).replace(
            tzinfo=None, second=0, microsecond=0)
        record_run(con, DagRun("later", [StepRun("load", "failed", attempts=1, duration_s=1.0,
                                                 started_at=t0,
                                                 finished_at=t0 + timedelta(seconds=1),
                                                 error="boom")],
                               1.0, pipeline="lakehouse", started_at=t0,
                               finished_at=t0 + timedelta(seconds=1)), trigger="schedule")
        html, _ = dashboard.build(con, now=NOW)
        assert '<i aria-hidden="true">✕</i>failed</span>' in html and "schedule" in html
        assert f"{t0:%Y-%m-%d %H:%M} UTC" in html
    finally:
        con.close()


def test_empty_database_renders_every_section_as_unavailable():
    con = duckdb.connect(":memory:")
    try:
        html, sections = dashboard.build(con, now=NOW)
    finally:
        con.close()
    parse(html)
    assert all(s.run is None and s.missing for s in sections.values())
    assert html.count("Not available:") == 4
    assert "not recorded" in html and "none recorded" in html
    assert "<b>—</b>" in html


def test_write_and_cli(fixture_db, tmp_path, capsys):
    out = dashboard.write(fixture_db, tmp_path / "a" / "dash.html", now=NOW)
    assert out.read_text().startswith("<!doctype html>")
    target = tmp_path / "b" / "dashboard.html"
    assert cli.main(["dashboard", "--db", fixture_db, "--out", str(target),
                     "--title", "Mine " + EVIL]) == 0
    html = target.read_text()
    assert "<title>Mine &lt;script&gt;" in html and "<script" not in html
    assert f"wrote {target}" in capsys.readouterr().out
    assert cli.main(["dashboard", "--db", str(tmp_path / "none.duckdb")]) == 1


def test_cli_warns_about_empty_sections(tmp_path, caplog):
    empty = tmp_path / "empty.duckdb"
    duckdb.connect(str(empty)).close()
    with caplog.at_level("WARNING"):
        assert cli.main(["dashboard", "--db", str(empty),
                         "--out", str(tmp_path / "d.html")]) == 0
    assert sum("section left empty" in r.message for r in caplog.records) == 4
