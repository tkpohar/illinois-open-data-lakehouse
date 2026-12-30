"""A static HTML dashboard over the gold layer and the operational tables.

One self-contained file: inline CSS and SVG, no JavaScript and no external assets, so it
opens from disk, can be attached to a CI run or served by any static host. Every number
comes from the analysis notebooks (``lakehouse.analysis``), so the dashboard and the
reports never disagree. Every value from the data is HTML-escaped. Each chart has a
table view next to it. See ``docs/dashboard.md``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from html import escape
from pathlib import Path
from typing import Any

import duckdb

from lakehouse import metrics
from lakehouse.analysis import NOTEBOOKS
from lakehouse.analysis import notebook as nbk

log = logging.getLogger(__name__)

DEFAULT_DASHBOARD = Path("data/reports/dashboard.html")

#: Parameters per notebook. The 311 table ranks departments by volume and shows the
#: largest, so no department is dropped for being small.
PARAMS: dict[str, dict[str, int]] = {
    "crime-trends": {},
    "311-response": {"min_requests": 0},
    "taxi-demand": {},
    "311-vs-crime": {},
}
TOP_DEPARTMENTS = 10
DAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")

# Colours from the validated reference palette (dataviz skill): categorical slots 1-2,
# the blue sequential ramp, the status palette and the chart chrome, each mode its own
# steps. Orange is below 3:1 on the light surface, so every chart prints its values or
# has a table view.
CSS = """
.dash{color-scheme:light;--page:#f9f9f9;--surface:#fff;--ink:#191919;--ink2:#666;
--grid:#e7e7e7;--axis:#c2c2c2;--ring:rgba(11,11,11,.10);--s1:#257de0;--s2:#f47230;
--good:#0aac23;--warning:#fbb315;--critical:#dc3c3d;--q0:#cce3fd;--q1:#9dc8f7;
--q2:#6aabf1;--q3:#338ced;--q4:#2370cd;--q5:#1757ac;--q6:#0e3d7e;--zero:#efefef}
@media (prefers-color-scheme:dark){.dash{color-scheme:dark;--page:#0b0b0b;
--surface:#191919;--ink:#efefef;--ink2:#9c9c9c;--grid:#303030;--axis:#474747;
--ring:rgba(255,255,255,.10);--s1:#338ced;--s2:#e76624;--q0:#0f4a96;--q1:#1757ac;
--q2:#2370cd;--q3:#338ced;--q4:#6aabf1;--q5:#9dc8f7;--q6:#cce3fd;--zero:#262626}}
*{box-sizing:border-box}
body{margin:0}
.dash{background:var(--page);color:var(--ink);min-height:100vh;
font:15px/1.5 system-ui,-apple-system,"Segoe UI",sans-serif}
.dash main{max-width:1120px;margin:0 auto;padding:24px 16px 48px}
.dash h1{font-size:1.6rem;margin:0}.dash h2{font-size:1.15rem;margin:0 0 4px}
.dash h3{font-size:1rem;margin:16px 0 4px}
.muted{color:var(--ink2)}.small{font-size:.85rem}.nowrap{white-space:nowrap}
.panel{background:var(--surface);border-radius:12px;box-shadow:0 0 0 1px var(--ring);
padding:16px 20px;margin-top:20px}
.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;
margin-top:16px}
.tile{background:var(--surface);border-radius:12px;box-shadow:0 0 0 1px var(--ring);
padding:12px 16px}.tile b{display:block;font-size:1.6rem;font-weight:600}
.tile.hero b{font-size:3rem;line-height:1.1}
.status{font-weight:600}.status i{font-style:normal;display:inline-block;width:1.2em;
height:1.2em;border-radius:50%;text-align:center;line-height:1.2em;font-size:.8em;
margin-right:6px;color:#fff}
.st-good i{background:var(--good)}.st-critical i{background:var(--critical)}
.st-warning i{background:var(--warning);color:#0b0b0b}.st-none i{background:var(--axis)}
.legend{display:flex;gap:16px;flex-wrap:wrap;font-size:.85rem;color:var(--ink2);
margin:4px 0 8px}.legend span::before{content:"";display:inline-block;width:10px;
height:10px;border-radius:2px;margin-right:6px;background:var(--c)}
.legend .outline::before{background:none;box-shadow:inset 0 0 0 1.5px var(--s1)}
svg{display:block;width:100%;height:auto;overflow:visible}
svg text{fill:var(--ink2);font-size:11px;font-family:inherit}
svg .val{fill:var(--ink)}svg .grid{stroke:var(--grid);stroke-width:1}
svg .axis{stroke:var(--axis);stroke-width:1}
svg .s1{fill:var(--s1)}svg .s2{fill:var(--s2)}
svg .partial{fill:none;stroke:var(--s1);stroke-width:1.5}
svg .line1{fill:none;stroke:var(--s1);stroke-width:2;stroke-linejoin:round;
stroke-linecap:round}svg .line2{fill:none;stroke:var(--s2);stroke-width:2;
stroke-linejoin:round;stroke-linecap:round}svg .hit{fill:transparent}
svg .q0{fill:var(--q0)}svg .q1{fill:var(--q1)}svg .q2{fill:var(--q2)}
svg .q3{fill:var(--q3)}svg .q4{fill:var(--q4)}svg .q5{fill:var(--q5)}
svg .q6{fill:var(--q6)}svg .zero{fill:var(--zero)}
details{margin-top:8px}summary{cursor:pointer;color:var(--ink2);font-size:.85rem}
.wrap{overflow-x:auto}table{border-collapse:collapse;width:100%;font-size:.85rem;
margin-top:6px}th,td{text-align:left;padding:4px 8px;border-bottom:1px solid var(--grid)}
th{color:var(--ink2);font-weight:600}td.num{text-align:right;
font-variant-numeric:tabular-nums}
.cols{display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:24px}
@media (forced-colors:active){svg .s1,svg .s2,svg [class^=q]{fill:CanvasText}}
"""


# --- values ---------------------------------------------------------------------------


def fmt(value: Any, digits: int = 1) -> str:
    """Human-readable, HTML-escaped value."""
    if value is None:
        return "—"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:,.{digits}f}"
    if isinstance(value, datetime):
        return escape(value.strftime("%Y-%m-%d %H:%M"))
    if isinstance(value, date):
        return escape(value.isoformat())
    return escape(str(value))


def ticks(vmax: float, integer: bool = False, most: int = 5) -> list[float]:
    """Axis ticks from 0: the smallest 1, 2, 2.5 or 5 x 10^k step that covers ``vmax``
    in at most ``most`` steps (whole-number steps only for counts)."""
    if vmax <= 0:
        return [0.0, 1.0]
    exp = 10.0 ** int(f"{vmax / most:e}".split("e")[1])
    multiples = (1, 2, 5, 10) if integer else (1, 2, 2.5, 5, 10)
    step = next(m * exp for m in multiples if m * exp * most >= vmax)
    if integer:
        step = max(1.0, step)
    n = int(-(-vmax // step))
    return [step * i for i in range(n + 1)]


def plural(n: Any, word: str) -> str:
    return f"{fmt(n)} {word}" + ("" if n == 1 else "s")


def _num(value: float) -> str:
    return f"{value:.1f}".rstrip("0").rstrip(".")


def _tick_label(value: float) -> str:
    return f"{value:,.0f}" if value == int(value) else f"{value:,.1f}"


# --- charts ---------------------------------------------------------------------------


def _bar_path(x: float, y: float, w: float, base: float, r: float = 4.0) -> str:
    """A bar from the baseline up to ``y``: 4px rounded data-end, square at the base."""
    h = base - y
    r = min(r, w / 2, h)
    return (f"M{_num(x)},{_num(base)}V{_num(y + r)}Q{_num(x)},{_num(y)} {_num(x + r)},{_num(y)}"
            f"H{_num(x + w - r)}Q{_num(x + w)},{_num(y)} {_num(x + w)},{_num(y + r)}"
            f"V{_num(base)}Z")


def _gridlines(marks: Sequence[float], x1: float, x2: float, base: float,
               plot_h: float, suffix: str = "") -> list[str]:
    out = []
    for i, v in enumerate(marks):
        y = base - plot_h * v / marks[-1]
        cls = "axis" if i == 0 else "grid"
        out.append(f'<line class="{cls}" x1="{_num(x1)}" x2="{_num(x2)}" y1="{_num(y)}" '
                   f'y2="{_num(y)}"/><text x="{_num(x1 - 6)}" y="{_num(y + 4)}" '
                   f'text-anchor="end">{_tick_label(v)}{suffix}</text>')
    return out


def column_chart(points: Sequence[tuple[str, float, bool]], label: str,
                 unit: str = "crimes", width: int = 720, height: int = 220) -> str:
    """Vertical bars for (label, value, complete) points. Incomplete periods are drawn
    as outlines, so they are not read as real drops."""
    if not points:
        return '<p class="muted">No data yet.</p>'
    left, bottom, top = 44, 24, 8
    plot_w, plot_h = width - left - 4, height - bottom - top
    marks = ticks(max(v for _, v, _ in points), integer=True)
    ymax = marks[-1]
    base = top + plot_h
    band = plot_w / len(points)
    bar = min(24.0, band * 0.7)
    out = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{escape(label)}">']
    out += _gridlines(marks, left, width - 4, base, plot_h)
    every = max(1, -(-len(points) // 12))  # at most ~12 axis labels
    for i, (name, value, complete) in enumerate(points):
        x = left + i * band + (band - bar) / 2
        y = base - plot_h * (value / ymax)
        tip = f"{escape(name)}: {fmt(value)} {escape(unit)}" + ("" if complete else
                                                               " (partial month)")
        shape = (_bar_path(x, y, bar, base) if value > 0
                 else f"M{_num(x)},{_num(base)}H{_num(x + bar)}")
        cls = "s1" if complete else "partial"
        out.append(f'<path class="{cls}" d="{shape}"><title>{tip}</title></path>')
        if i % every == 0:
            out.append(f'<text x="{_num(x + bar / 2)}" y="{height - 6}" '
                       f'text-anchor="middle">{escape(name)}</text>')
    out.append("</svg>")
    return "".join(out)


def _bin(value: float, vmax: float) -> str:
    if value <= 0 or vmax <= 0:
        return "zero"
    return f"q{min(6, int(7 * value / vmax))}"


def heatmap(rows: Sequence[dict[str, Any]], label: str) -> str:
    """Hour (rows) by weekday (columns) grid of trips per day, one blue ramp; cells with
    no trips are grey. Weekdays the data never covers are left empty."""
    if not rows:
        return '<p class="muted">No data yet.</p>'
    keys = [d.lower() for d in DAYS]
    values = [r[k] for r in rows for k in keys if r.get(k) is not None]
    vmax = max(values, default=0)
    cell_w, cell_h, gap, left, top = 40, 12, 2, 44, 18
    width = left + 7 * (cell_w + gap)
    height = top + len(rows) * (cell_h + gap) + 4
    out = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{escape(label)}" '
           f'style="max-width:{width * 1.4:.0f}px">']
    for j, day in enumerate(DAYS):
        out.append(f'<text x="{left + j * (cell_w + gap) + cell_w / 2:.0f}" y="12" '
                   f'text-anchor="middle">{day}</text>')
    for i, row in enumerate(rows):
        y = top + i * (cell_h + gap)
        if row["hour"] % 3 == 0:
            out.append(f'<text x="{left - 6}" y="{y + cell_h - 2}" text-anchor="end">'
                       f'{row["hour"]:02d}:00</text>')
        for j, key in enumerate(keys):
            value = row.get(key)
            if value is None:
                continue
            x = left + j * (cell_w + gap)
            out.append(f'<rect class="{_bin(value, vmax)}" x="{x}" y="{y}" width="{cell_w}" '
                       f'height="{cell_h}" rx="2"><title>{DAYS[j]} {row["hour"]:02d}:00: '
                       f'{fmt(float(value))} trips per day</title></rect>')
    out.append("</svg>")
    return "".join(out)


def heatmap_legend(vmax: float) -> str:
    steps = "".join(f'<span style="--c:var(--q{i})"></span>' for i in range(7))
    return (f'<div class="legend"><span style="--c:var(--zero)">none</span>{steps}'
            f"<em>0 to {fmt(float(vmax))} trips per day</em></div>")


def line_chart(xs: Sequence[int], series: Sequence[tuple[str, str, Sequence[float | None]]],
               label: str, width: int = 480, height: int = 220) -> str:
    """Lines over the hours of the day on one shared percentage axis. The legend above
    the chart names the series; each point has a hover target with its value."""
    if not xs:
        return '<p class="muted">No data yet.</p>'
    left, right, bottom, top = 40, 8, 24, 8
    plot_w, plot_h = width - left - right, height - bottom - top
    vals = [v for _, _, ys in series for v in ys if v is not None]
    marks = ticks(max(vals, default=0))
    ymax = marks[-1]
    base = top + plot_h
    step = plot_w / max(1, len(xs) - 1)
    out = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{escape(label)}">']
    out += _gridlines(marks, left, left + plot_w, base, plot_h, "%")
    for i, x in enumerate(xs):
        if x % 3 == 0:
            out.append(f'<text x="{_num(left + i * step)}" y="{height - 6}" '
                       f'text-anchor="middle">{x:02d}</text>')
    for name, cls, ys in series:
        pts = [(left + i * step, base - plot_h * (y or 0) / ymax) for i, y in enumerate(ys)]
        out.append(f'<polyline class="{cls}" points="'
                   + " ".join(f"{_num(px)},{_num(py)}" for px, py in pts) + '"/>')
        for (px, py), x, y in zip(pts, xs, ys, strict=True):
            out.append(f'<circle class="hit" cx="{_num(px)}" cy="{_num(py)}" r="6">'
                       f"<title>{escape(name)}, {x:02d}:00: {fmt(y)}% of the day's trips"
                       f"</title></circle>")
    out.append("</svg>")
    return "".join(out)


def paired_bars(rows: Sequence[tuple[str, float | None, float | None]],
                names: tuple[str, str], label: str, width: int = 720) -> str:
    """Two horizontal bars per row on a 0-100% scale, each with its value printed."""
    if not rows:
        return '<p class="muted">No data yet.</p>'
    left, bar_h, gap, row_gap, top = 260, 10, 2, 12, 4
    plot_w = width - left - 56
    row_h = 2 * bar_h + gap + row_gap
    height = top + len(rows) * row_h + 18
    out = [f'<svg viewBox="0 0 {width} {height}" role="img" aria-label="{escape(label)}">']
    for pct in (0, 25, 50, 75, 100):
        x = left + plot_w * pct / 100
        out.append(f'<line class="{"axis" if pct == 0 else "grid"}" x1="{_num(x)}" '
                   f'x2="{_num(x)}" y1="{top}" y2="{height - 18}"/><text x="{_num(x)}" '
                   f'y="{height - 4}" text-anchor="middle">{pct}%</text>')
    for i, (name, a, b) in enumerate(rows):
        y = top + i * row_h
        short = name if len(name) <= 38 else name[:37] + "…"
        out.append(f'<text class="val" x="{left - 8}" y="{y + bar_h + 4}" '
                   f'text-anchor="end">{escape(short)}<title>{escape(name)}</title></text>')
        for k, (value, cls) in enumerate(((a, "s1"), (b, "s2"))):
            by = y + k * (bar_h + gap)
            if value is None:
                out.append(f'<text x="{left + 4}" y="{by + bar_h - 1}">no data</text>')
                continue
            w = plot_w * max(0.0, min(100.0, value)) / 100
            if w > 0:
                r = min(4.0, w / 2, bar_h / 2)
                d = (f"M{left},{by}H{_num(left + w - r)}Q{_num(left + w)},{by} "
                     f"{_num(left + w)},{_num(by + r)}V{_num(by + bar_h - r)}"
                     f"Q{_num(left + w)},{by + bar_h} {_num(left + w - r)},{by + bar_h}"
                     f"H{left}Z")
                out.append(f'<path class="{cls}" d="{d}"><title>{escape(name)}, '
                           f'{escape(names[k])}: {fmt(value)}%</title></path>')
            out.append(f'<text class="val" x="{_num(left + w + 4)}" y="{by + bar_h - 1}">'
                       f"{fmt(value)}%</text>")
    out.append("</svg>")
    return "".join(out)


def table(rows: Sequence[dict[str, Any]], columns: Sequence[tuple[str, str]],
          summary: str = "Table view") -> str:
    """A collapsed table view: every value a chart shows, without hovering."""
    if not rows:
        return ""
    head = "".join(f"<th>{escape(title)}</th>" for _, title in columns)
    body = []
    for r in rows:
        cells = []
        for key, _ in columns:
            v = r.get(key)
            num = isinstance(v, (int, float)) and not isinstance(v, bool)
            cells.append(f'<td class="num">{fmt(v)}</td>' if num else f"<td>{fmt(v)}</td>")
        body.append("<tr>" + "".join(cells) + "</tr>")
    return (f"<details><summary>{escape(summary)}</summary><div class=\"wrap\"><table>"
            f"<thead><tr>{head}</tr></thead><tbody>{''.join(body)}</tbody></table></div>"
            "</details>")


# --- data -----------------------------------------------------------------------------


@dataclass
class Section:
    notebook: str
    run: nbk.Execution | None
    missing: str | None = None


def run_notebook(con: duckdb.DuckDBPyConnection, name: str) -> Section:
    try:
        return Section(name, nbk.execute(NOTEBOOKS[name], con, PARAMS.get(name)))
    except nbk.MissingTableError as exc:
        return Section(name, None, str(exc))


def _exists(con: duckdb.DuckDBPyConnection, table_name: str) -> bool:
    schema, name = table_name.split(".")
    return bool(con.execute(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_schema = ? AND table_name = ?", [schema, name]).fetchone()[0])


def last_pipeline_run(con: duckdb.DuckDBPyConnection) -> dict[str, Any] | None:
    if not _exists(con, "ops.pipeline_runs"):
        return None
    cur = con.execute("SELECT run_id, status, finished_at, duration_s, steps, failed, "
                      "trigger FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 1")
    row = cur.fetchone()
    return dict(zip([d[0] for d in cur.description], row, strict=True)) if row else None


def latest_checks(con: duckdb.DuckDBPyConnection) -> dict[str, int] | None:
    """Status counts of each check's most recent result (read-only)."""
    if not _exists(con, "quality.results"):
        return None
    rows = con.execute("""
        SELECT status, count(*) FROM (
            SELECT status, row_number() OVER (
                PARTITION BY check_type, target,
                CASE WHEN check_type = 'anomaly' THEN 'z_score' ELSE check_name END
                ORDER BY checked_at DESC) AS rn
            FROM quality.results) WHERE rn = 1 GROUP BY status""").fetchall()
    return {s: int(n) for s, n in rows}


# --- page -----------------------------------------------------------------------------


def _status(kind: str, icon: str, text: str) -> str:
    return f'<span class="status st-{kind}"><i aria-hidden="true">{icon}</i>{escape(text)}</span>'


def _tile(title: str, value: str, note: str = "", hero: bool = False) -> str:
    cls = "tile hero" if hero else "tile"
    return (f'<div class="{cls}"><span class="muted small">{escape(title)}</span>'
            f"<b>{value}</b><span class=\"muted small\">{note}</span></div>")


def _missing(section: Section) -> str:
    return (f'<p class="muted">Not available: {escape(section.missing or "")}</p>')


def _first(section: Section, cell: str) -> dict[str, Any]:
    rows = section.run[cell].as_dicts() if section.run else []
    return rows[0] if rows else {}


def _ops_tiles(con: duckdb.DuckDBPyConnection) -> list[str]:
    run = last_pipeline_run(con)
    if run is None:
        run_tile = _tile("Last pipeline run", _status("none", "?", "not recorded"))
    else:
        ok = run["status"] == "success"
        badge = _status("good", "✓", "succeeded") if ok else _status("critical", "✕", "failed")
        run_tile = _tile("Last pipeline run", badge,
                         f"{fmt(run['finished_at'])} UTC · {fmt(run['duration_s'])} s · "
                         f"{fmt(run['trigger'])}")
    checks = latest_checks(con)
    if not checks:
        dq_tile = _tile("Data-quality checks", _status("none", "?", "none recorded"))
    else:
        total = sum(checks.values())
        failing, warning = checks.get("fail", 0), checks.get("warn", 0)
        if failing:
            badge = _status("critical", "✕", f"{failing} failing")
        elif warning:
            badge = _status("warning", "!", f"{warning} warning")
        else:
            badge = _status("good", "✓", "all passing")
        dq_tile = _tile("Data-quality checks", badge,
                        f"{fmt(checks.get('pass', 0))} of {fmt(total)} passing")
    return [run_tile, dq_tile]


def _crime_panel(s: Section) -> str:
    out = ['<section class="panel"><h2>Crime</h2>']
    if s.run is None:
        return "".join([*out, _missing(s), "</section>"])
    cov = _first(s, "coverage")
    out.append(f'<p class="muted small">{fmt(cov.get("first_day"))} to '
               f'{fmt(cov.get("last_day"))} · {fmt(cov.get("areas"))} community areas</p>')
    monthly = s.run["monthly"].as_dicts()
    out.append("<h3>Crimes per month, citywide</h3>")
    out.append('<div class="legend"><span style="--c:var(--s1)">complete month</span>'
               '<span class="outline">partial month (fewer days)</span></div>')
    out.append(column_chart([(r["month"], float(r["crimes"]), bool(r["complete"]))
                             for r in monthly], "Crimes per month, citywide"))
    out.append(table(monthly, [("month", "Month"), ("crimes", "Crimes"),
                               ("change_pct", "Change %"), ("violent_pct", "Violent %"),
                               ("arrest_rate_pct", "Arrest rate %"),
                               ("complete", "Complete")]))
    top = s.run["top_areas"].as_dicts()
    changes = s.run["period_change"].as_dicts()
    window = s.run.params["window_days"]
    out.append('<div class="cols"><div>')
    out.append(f"<h3>Busiest areas, last {window} days</h3>")
    out.append(_simple_table(top, [("rank", "#"), ("area", "Area"), ("crimes", "Crimes"),
                                   ("share_pct", "Share %"),
                                   ("arrest_rate_pct", "Arrest rate %")]))
    out.append("</div><div>")
    out.append(f"<h3>Clear changes against the {window} days before</h3>")
    clear = [r for r in changes if r["direction"] != "no clear change"]
    if clear:
        out.append(_simple_table(clear, [("area", "Area"), ("direction", "Direction"),
                                         ("current_crimes", "Now"),
                                         ("previous_crimes", "Before"), ("z", "z")]))
    else:
        out.append(f'<p class="muted">No area changed by more than chance would explain '
                   f'({len(changes)} areas compared).</p>')
    out.append("</div></div></section>")
    return "".join(out)


def _simple_table(rows: Sequence[dict[str, Any]], columns: Sequence[tuple[str, str]]) -> str:
    if not rows:
        return '<p class="muted">No rows.</p>'
    inner = table(rows, columns)
    # an always-open table: the same markup without the <details> wrapper
    return inner.replace("<details><summary>Table view</summary>", "").replace(
        "</details>", "")


def _service_panel(s: Section) -> str:
    out = ['<section class="panel"><h2>311 service requests</h2>']
    if s.run is None:
        return "".join([*out, _missing(s), "</section>"])
    sla = s.run.params["sla_hours"]
    depts = s.run["departments"].as_dicts()[:TOP_DEPARTMENTS]
    out.append(f"<h3>Completed within {sla} hours, largest departments</h3>")
    out.append(f'<p class="muted small">The first bar counts open requests older than '
               f"{sla} hours as missed; the second, as most dashboards do, only looks at "
               f"completed requests. A gap between them is a backlog.</p>")
    names = ("open requests count as missed", "completed requests only")
    out.append(f'<div class="legend"><span style="--c:var(--s1)">{names[0]}</span>'
               f'<span style="--c:var(--s2)">{names[1]}</span></div>')
    out.append(paired_bars([(r["department"], r["sla_pct"], r["naive_sla_pct"])
                            for r in depts], names, f"Requests within {sla} hours"))
    out.append(table(depts, [("department", "Department"), ("requests", "Requests"),
                             ("open", "Open"), ("median_hours", "Median h"),
                             ("p90_hours", "p90 h"), ("sla_eligible", "Judged"),
                             ("sla_pct", "Within target %"),
                             ("naive_sla_pct", "Completed only %")]))
    out.append("</section>")
    return "".join(out)


def _taxi_panel(s: Section) -> str:
    out = ['<section class="panel"><h2>Taxi demand</h2>']
    if s.run is None:
        return "".join([*out, _missing(s), "</section>"])
    grid = s.run["week_grid"].as_dicts()
    hours = s.run["hours"].as_dicts()
    out.append('<div class="cols"><div><h3>Trips per day, by hour and weekday</h3>')
    vmax = max((r[d.lower()] for r in grid for d in DAYS if r.get(d.lower()) is not None),
               default=0)
    out.append(heatmap_legend(float(vmax)))
    out.append(heatmap(grid, "Average taxi trips per day by hour and weekday"))
    out.append(table(grid, [("hour", "Hour"), *[(d.lower(), d) for d in DAYS]]))
    out.append("</div><div><h3>Share of the day's trips by hour</h3>")
    out.append('<div class="legend"><span style="--c:var(--s1)">working days</span>'
               '<span style="--c:var(--s2)">weekends and holidays</span></div>')
    out.append(line_chart([r["hour"] for r in hours],
                          [("Working days", "line1", [r["working_share_pct"] for r in hours]),
                           ("Other days", "line2", [r["other_share_pct"] for r in hours])],
                          "Share of the day's taxi trips by hour"))
    out.append(table(hours, [("hour", "Hour"), ("working_day_trips", "Working day trips"),
                             ("other_day_trips", "Other day trips"),
                             ("working_share_pct", "Working %"),
                             ("other_share_pct", "Other %")]))
    out.append("</div></div></section>")
    return "".join(out)


def _versus_panel(s: Section) -> str:
    out = ['<section class="panel"><h2>311 requests and crime</h2>']
    if s.run is None:
        return "".join([*out, _missing(s), "</section>"])
    cov = _first(s, "coverage")
    corr = _first(s, "correlation")
    within = _first(s, "within_areas")
    if not cov.get("overlap"):
        out.append('<p class="muted">The crime and 311 data share no days yet, so they '
                   "cannot be compared.</p></section>")
        return "".join(out)
    rho = corr.get("spearman")
    interval = (f"95% interval {fmt(corr.get('spearman_low'), 2)} to "
                f"{fmt(corr.get('spearman_high'), 2)}" if rho is not None else
                f"needs at least {s.run.params['min_areas']} areas")
    out.append('<div class="tiles">')
    out.append(_tile("Across areas (rank correlation)", fmt(rho, 2),
                     f"{fmt(corr.get('areas'))} areas · {interval}"))
    out.append(_tile("Within areas, month to month", fmt(within.get("r"), 2),
                     f"{fmt(within.get('area_months'))} area-months, size and month "
                     "effects removed"))
    out.append("</div>")
    out.append('<p class="muted small">A correlation describes; it does not explain. Both '
               "counts grow with an area's population, which is not in the data.</p>")
    out.append("</section>")
    return "".join(out)


TILE_METRICS = ("crimes", "crimes_per_day", "service_requests", "sr_open_requests",
                "sr_on_time_pct", "taxi_trips", "taxi_trips_per_day", "taxi_median_fare")


def kpi_value(con: duckdb.DuckDBPyConnection, metric_id: str) -> Any:
    """A KPI's value, or None when its tables are missing."""
    if not metrics.available(con, metric_id):
        return None
    try:
        return metrics.value(con, metric_id)
    except duckdb.CatalogException:  # a dimension table it joins is missing
        return None


def build(con: duckdb.DuckDBPyConnection, title: str = "Illinois open data lakehouse",
          now: datetime | None = None) -> tuple[str, dict[str, Section]]:
    """The dashboard HTML and the notebook results behind it."""
    now = now or datetime.now(timezone.utc)
    sections = {name: run_notebook(con, name) for name in PARAMS}
    crime, service = sections["crime-trends"], sections["311-response"]
    taxi = sections["taxi-demand"]
    # headline numbers are KPIs from the semantic layer (docs/kpis.md)
    kpi = {m: kpi_value(con, m) for m in TILE_METRICS}
    show = metrics.format_value
    cov = _first(crime, "coverage")
    tiles = [
        _tile("Crimes", show("crimes", kpi["crimes"]),
              f"{show('crimes_per_day', kpi['crimes_per_day'])} per day · "
              f'up to <span class="nowrap">{fmt(cov.get("last_day"))}</span>', hero=True),
        _tile("311 requests", show("service_requests", kpi["service_requests"]),
              f"{show('sr_open_requests', kpi['sr_open_requests'])} open · "
              f"{show('sr_on_time_pct', kpi['sr_on_time_pct'])} on time"),
        _tile("Taxi trips", show("taxi_trips", kpi["taxi_trips"]),
              f"{show('taxi_trips_per_day', kpi['taxi_trips_per_day'])} per day · "
              f"{show('taxi_median_fare', kpi['taxi_median_fare'])} median fare"),
    ]
    tiles += _ops_tiles(con)
    page = [
        "<!doctype html>",
        '<html lang="en"><head><meta charset="utf-8">',
        '<meta name="viewport" content="width=device-width, initial-scale=1">',
        f"<title>{escape(title)}</title><style>{CSS}</style></head>",
        '<body><div class="dash"><main>',
        f"<h1>{escape(title)}</h1>",
        f'<p class="muted small">Generated {escape(now.strftime("%Y-%m-%d %H:%M"))} UTC from '
        "the gold layer. The headline numbers are KPIs from the metrics layer "
        "(<code>lakehouse metrics</code>); the charts come from the analysis notebooks "
        "(<code>lakehouse analysis</code>); hover a mark for its value, or open a table "
        "view.</p>",
        f'<div class="tiles">{"".join(tiles)}</div>',
        _crime_panel(crime),
        _service_panel(service),
        _taxi_panel(taxi),
        _versus_panel(sections["311-vs-crime"]),
        "</main></div></body></html>",
    ]
    return "\n".join(page) + "\n", sections


def write(db: Path | str, out: Path | str = DEFAULT_DASHBOARD,
          now: datetime | None = None,
          connect: Callable[..., duckdb.DuckDBPyConnection] = duckdb.connect) -> Path:
    """Build the dashboard from ``db`` (opened read-only) and write it to ``out``."""
    con = connect(str(db), read_only=True)
    try:
        html, _ = build(con, now=now)
    finally:
        con.close()
    path = Path(out)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(html)
    log.info("Wrote dashboard to %s", path, extra={"path": str(path)})
    return path
