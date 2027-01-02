"""Command-line entry point: `lakehouse ingest <source>`."""

from __future__ import annotations

import argparse
import logging
import os
import time

from lakehouse.config import load_sources
from lakehouse.drift import SEVERITIES, compare
from lakehouse.ingestion.socrata import SocrataClient
from lakehouse.logging_setup import configure_logging, run_context
from lakehouse.reference import SeedError, load_all
from lakehouse.schema import format_schema
from lakehouse.silver import geo as silver_geo
from lakehouse.silver.registry import REGISTRY, Context
from lakehouse.silver.typing import BuildResult
from lakehouse.status import collect_status, format_status, status_json
from lakehouse.storage.bronze import DEFAULT_DB, BronzeStore
from lakehouse.storage.export import DEFAULT_EXPORT_DIR, export_all, export_source

log = logging.getLogger("lakehouse.cli")



def _add_alert_args(parser: argparse.ArgumentParser, warnings: bool = False) -> None:
    group = parser.add_argument_group(
        "alerts", "Notify on failure (see docs/alerting.md); the log always gets one")
    group.add_argument("--alert-webhook", action="append", default=[], metavar="URL",
                       help="POST alerts here (repeatable; also $LAKEHOUSE_ALERT_WEBHOOK)")
    group.add_argument("--alert-format", choices=["json", "slack"], default=None,
                       help="Webhook payload: the alert as JSON (default), or Slack "
                       "{\"text\": ...} (also $LAKEHOUSE_ALERT_FORMAT)")
    group.add_argument("--alert-file", action="append", default=[], metavar="PATH",
                       help="Append alerts as JSON lines to this file (repeatable)")
    group.add_argument("--alert-github", action="store_true",
                       help="Emit GitHub Actions ::error / ::warning annotations")
    group.add_argument("--no-alerts", action="store_true", help="Send no alerts")
    if warnings:
        group.add_argument("--alert-warnings", action="store_true",
                           help="Also alert on warning-severity failures")


def build_parser() -> argparse.ArgumentParser:
    """The full ``lakehouse`` argument parser (also used to validate commands in the docs)."""
    parser = argparse.ArgumentParser(prog="lakehouse")
    parser.add_argument(
        "--log-json", action="store_true", help="Emit logs as JSON lines (one object per line)"
    )
    parser.add_argument("--log-level", default="INFO", help="Logging level (default: INFO)")
    parser.add_argument(
        "--profile", default=None,
        help="Config profile from config/profiles.yaml (also $LAKEHOUSE_PROFILE)")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("sources", help="List configured sources")

    ingest = sub.add_parser("ingest", help="Ingest a source into the bronze layer")
    ingest.add_argument("source")
    ingest.add_argument("--max-records", type=int, default=5000)
    ingest.add_argument("--full", action="store_true", help="Ignore the stored watermark")
    ingest.add_argument("--db", default=str(DEFAULT_DB))
    ingest.add_argument("--run-id", default=None, help="Override the generated run ID")
    ingest.add_argument(
        "--fail-on-drift",
        choices=SEVERITIES,
        default=None,
        help="Exit with status 2 if this run's schema drift reaches this severity",
    )

    dedupe = sub.add_parser(
        "dedupe", help="Report duplicate versions in bronze and compact to the latest per key"
    )
    dedupe.add_argument("source")
    dedupe.add_argument("--db", default=str(DEFAULT_DB))
    dedupe.add_argument(
        "--dry-run", action="store_true", help="Only report counts; do not remove rows"
    )

    schema = sub.add_parser("schema", help="Show the inferred schema captured for a source")
    schema.add_argument("source")
    schema.add_argument("--db", default=str(DEFAULT_DB))
    schema.add_argument("--run-id", default=None, help="Snapshot of a specific run")
    schema.add_argument("--history", action="store_true", help="List all snapshots")
    schema.add_argument("--json", action="store_true", help="Print the snapshot as JSON")

    drift = sub.add_parser("drift", help="Compare schema snapshots between runs")
    drift.add_argument("source")
    drift.add_argument("--db", default=str(DEFAULT_DB))
    drift.add_argument("--from", dest="from_run", default=None, help="Baseline run ID")
    drift.add_argument("--to", dest="to_run", default=None, help="Compared run ID")
    drift.add_argument("--json", action="store_true", help="Print the report as JSON")
    drift.add_argument("--history", action="store_true", help="List stored drift events")
    drift.add_argument(
        "--fail-on",
        choices=SEVERITIES,
        default=None,
        help="Exit with status 2 if drift reaches this severity",
    )

    export = sub.add_parser(
        "export", help="Export bronze tables to Parquet, partitioned by ingest date"
    )
    export.add_argument("source", nargs="?", help="Source to export (default: all)")
    export.add_argument("--db", default=str(DEFAULT_DB))
    export.add_argument("--out", default=str(DEFAULT_EXPORT_DIR), help="Output directory")
    export.add_argument(
        "--latest", action="store_true", help="Export the latest-per-key view instead"
    )

    status = sub.add_parser("status", help="Ingestion metrics per source")
    status.add_argument("--db", default=str(DEFAULT_DB))
    status.add_argument("--json", action="store_true", help="Print metrics as JSON")
    status.add_argument(
        "--stale-hours",
        type=float,
        default=36.0,
        help="Flag sources whose last run is older than this (default: 36)",
    )

    silver = sub.add_parser(
        "silver",
        help="Run silver transforms in dependency order (default: all)",
        description="Runs the named transforms plus everything downstream of them.",
    )
    silver.add_argument("names", nargs="*", metavar="TRANSFORM", help="Transforms to run")
    silver.add_argument("--db", default=str(DEFAULT_DB))
    silver.add_argument("--list", action="store_true", help="Show the plan without running")
    silver.add_argument(
        "--upstream", action="store_true", help="Also run the selected steps' dependencies"
    )
    silver.add_argument(
        "--no-downstream", action="store_true", help="Do not run dependent steps"
    )
    silver.add_argument("--areas", default=None, help="Community-area boundaries (GeoJSON)")
    silver.add_argument("--area-property", default=None)
    silver.add_argument(
        "--dq-gate", action="store_true",
        help="Run each table's DQ suite after its build; an error-severity failure fails the "
        "step and skips its dependents",
    )
    silver.add_argument(
        "--full-refresh",
        action="store_true",
        help="Rebuild tables from scratch instead of processing only new bronze rows",
    )

    geo = sub.add_parser(
        "geo", help="Validate coordinates and look up community areas in a silver table"
    )
    geo.add_argument("table", choices=sorted(t.split(".")[1] for t in silver_geo.GEO_TABLES))
    geo.add_argument("--db", default=str(DEFAULT_DB))
    geo.add_argument("--areas", default=None, help="Community-area boundaries (GeoJSON)")
    geo.add_argument(
        "--area-property", default=None, help="GeoJSON property holding the area number"
    )

    seed = sub.add_parser("seed", help="Load reference data from seeds/ into reference.*")
    seed.add_argument("--db", default=str(DEFAULT_DB))
    seed.add_argument("--force", action="store_true", help="Reload even if unchanged")

    fresh = sub.add_parser("freshness", help="Check ingestion and data freshness per source")
    fresh.add_argument("sources", nargs="*", metavar="SOURCE", help="Default: all sources")
    fresh.add_argument("--db", default=str(DEFAULT_DB))
    fresh.add_argument("--json", action="store_true")
    fresh.add_argument("--record", action="store_true", help="Store results in quality.results")
    fresh.add_argument(
        "--fail-on", choices=["warn", "error"], default="error",
        help="Exit 1 at this status or worse (default: error)",
    )

    anom = sub.add_parser("anomalies", help="Z-score anomaly detection on daily row counts")
    anom.add_argument("series", nargs="*", metavar="SERIES",
                      help="ingestion:<source> or events:<silver table> (default: all with data)")
    anom.add_argument("--db", default=str(DEFAULT_DB))
    anom.add_argument("--days", type=int, default=1, help="Evaluate the last N days")
    anom.add_argument("--window", type=int, default=28, help="Baseline days (default 28)")
    anom.add_argument("--threshold", type=float, default=3.0, help="|z| above this is anomalous")
    anom.add_argument("--min-history", type=int, default=7)
    anom.add_argument("--seasonal", action="store_true", help="Compare with the same weekday")
    anom.add_argument("--json", action="store_true")
    anom.add_argument("--severity", choices=["warn", "error"], default="error",
                      help="Severity of an anomaly (warn: report but exit 0)")
    anom.add_argument("--record", action="store_true", help="Store results in quality.results")

    checks = sub.add_parser("checks", help="Run all checks and query stored data-quality history")
    checks.add_argument(
        "action", choices=["run", "latest", "history", "runs", "trend", "report"]
    )
    checks.add_argument("--out", default=None, help="report: output HTML path")
    checks.add_argument("--db", default=str(DEFAULT_DB))
    checks.add_argument("--target", default=None, help="history: filter by table/source/series")
    checks.add_argument("--check", default=None, help="history: filter by check name")
    checks.add_argument("--status", default=None, choices=["pass", "warn", "fail", "skipped"])
    checks.add_argument("--limit", type=int, default=50)
    checks.add_argument("--days", type=int, default=30, help="trend: days to show")
    checks.add_argument("--json", action="store_true")
    checks.add_argument("--fail-fast", action="store_true",
                        help="run: stop at the first error-severity failure")
    checks.add_argument("--fail-on", choices=["warn", "error"], default="error",
                        help="run: exit 1 on this severity or worse (default: error)")
    checks.add_argument("--anomaly-severity", choices=["warn", "error"], default="warn",
                        help="run: severity of row-count anomalies (default: warn)")

    prof = sub.add_parser("profile", help="Profile the columns of a table")
    prof.add_argument("table", help="e.g. silver.crimes, or an unambiguous table name")
    prof.add_argument("--db", default=str(DEFAULT_DB))
    prof.add_argument("--columns", nargs="+", default=None, help="Only these columns")
    prof.add_argument("--top", type=int, default=5, help="Most frequent values per column")
    prof.add_argument("--sample", type=int, default=None, help="Profile a sample of N rows")
    prof.add_argument("--json", action="store_true")

    dq = sub.add_parser("dq", help="Run data-quality expectation suites")
    dq.add_argument("tables", nargs="*", metavar="TABLE", help="e.g. silver.crimes (default: all)")
    dq.add_argument("--db", default=str(DEFAULT_DB))
    dq.add_argument("--json", action="store_true", help="Print results as JSON")
    dq.add_argument("--gold", action="store_true",
                    help="Run the gold-layer suites (grain, keys, reconciliation) instead")
    dq.add_argument("--fail-on", choices=["warn", "error"], default="error",
                    help="Exit 1 on failures of this severity or worse (default: error)")
    dq.add_argument("--baseline", default=None,
                    help="Expected findings (JSON); exit 1 on new or resolved findings")
    dq.add_argument("--write-baseline", default=None, metavar="PATH",
                    help="Write the current findings as a baseline and exit 0")
    _add_alert_args(dq, warnings=True)

    fix = sub.add_parser("fixtures", help="Load the offline test fixtures (and seeds) into a DB")
    fix.add_argument("--db", default=str(DEFAULT_DB))
    fix.add_argument("--dir", default=None, help="Fixture directory (default: tests/fixtures)")
    fix.add_argument("--no-seed", action="store_true", help="Do not load reference seeds")
    dq.add_argument("--record", action="store_true", help="Store results in quality.results")

    docs = sub.add_parser("docs", help="Generate documentation from code")
    docs.add_argument("what", choices=["dictionary", "erd", "kpis", "catalog", "governance",
                                       "writeup"],
                      help="dictionary: silver data dictionary; erd: gold star-schema ERD; "
                      "kpis: the index and reference queries of docs/kpis.md; "
                      "catalog: the data catalog; governance: the generated tables of "
                      "docs/governance.md; writeup: the numbers, open roadmap items and "
                      "documentation map of docs/write-up.md")
    docs.add_argument("--out", default=None,
                      help="Output path (default: docs/data-dictionary.md, "
                      "docs/star-schema.md, docs/kpis.md, docs/catalog.md, "
                      "docs/governance.md or docs/write-up.md)")
    docs.add_argument(
        "--check", action="store_true", help="Exit 1 if the file is stale instead of writing"
    )

    run = sub.add_parser(
        "run", help="Run the whole pipeline: ingest -> silver -> gold -> gold checks")
    run.add_argument("--db", default=str(DEFAULT_DB))
    run.add_argument("--sources", nargs="+", default=None, metavar="SOURCE",
                     help="Sources to ingest (default: all configured)")
    run.add_argument("--fixtures", action="store_true",
                     help="Ingest the offline fixture files instead of calling the API")
    run.add_argument("--fixtures-dir", default=None,
                     help="Fixture directory for --fixtures (default: tests/fixtures)")
    run.add_argument("--max-records", type=int, default=5000,
                     help="Per-source record cap for API ingestion")
    run.add_argument("--full-refresh", action="store_true",
                     help="Ignore watermarks and rebuild silver from scratch")
    run.add_argument("--dq-gate", action="store_true",
                     help="Gate each silver build on its DQ suite")
    run.add_argument("--no-gold", action="store_true", help="Stop after silver")
    run.add_argument("--no-checks", action="store_true", help="Skip the gold checks")
    run.add_argument("--ingest-retries", type=int, default=3, metavar="N",
                     help="Attempts per source on network errors (default: 3)")
    run.add_argument("--retry-delay", type=float, default=60.0, metavar="SECONDS",
                     help="Wait before the first retry; doubles each time (default: 60)")
    run.add_argument("--select", nargs="+", default=None, metavar="STEP",
                     help="Run only these steps (add --with-upstream for their inputs)")
    run.add_argument("--with-upstream", action="store_true")
    run.add_argument("--fail-fast", action="store_true",
                     help="Stop at the first failed step")
    run.add_argument("--plan", action="store_true", help="Print the steps and exit")
    run.add_argument("--json", action="store_true", help="Print step results as JSON")
    run.add_argument("--json-out", default=None, metavar="PATH",
                     help="Also write the step results as JSON to this file")
    run.add_argument("--summary", default=None, metavar="PATH",
                     help="Append a Markdown summary to this file (e.g. $GITHUB_STEP_SUMMARY)")
    run.add_argument("--run-id", default=None, help="Override the generated run ID")
    run.add_argument("--trigger", default="cli",
                     help="Label stored with the run history (e.g. schedule, manual)")
    run.add_argument("--no-record", action="store_true",
                     help="Do not store the run in ops.pipeline_runs")
    _add_alert_args(run)

    runs = sub.add_parser("runs", help="Pipeline run history and duration metrics")
    runs.add_argument("--db", default=str(DEFAULT_DB))
    runs.add_argument("--limit", type=int, default=20, help="Runs to list (default: 20)")
    runs.add_argument("--failed", action="store_true", help="Only failed runs")
    runs.add_argument("--run-id", default=None, help="Show the steps of one run")
    runs.add_argument("--stats", action="store_true",
                      help="Duration metrics per step over the last --last runs")
    runs.add_argument("--last", type=int, default=30, metavar="N",
                      help="Window for --stats (default: 30 runs)")
    runs.add_argument("--slow-factor", type=float, default=2.0,
                      help="--stats: slow when the last duration exceeds this x median")
    runs.add_argument("--pipeline", default=None, help="Only this pipeline")
    runs.add_argument("--json", action="store_true", help="Print as JSON")

    bf = sub.add_parser(
        "backfill", help="Reload a date range into bronze, window by window")
    bf.add_argument("--start", metavar="YYYY-MM-DD",
                    help="First day to load (inclusive; required unless --history)")
    bf.add_argument("--end", metavar="YYYY-MM-DD",
                    help="Last day to load (inclusive; required unless --history)")
    bf.add_argument("--sources", nargs="+", default=None, metavar="SOURCE",
                    help="Sources to backfill (default: all configured)")
    bf.add_argument("--chunk", choices=["day", "week", "month"], default="month",
                    help="Window size; one API query per source and window (default: month)")
    bf.add_argument("--by", choices=["event", "updated"], default="event",
                    help="Filter on the event_column (default) or the incremental column")
    bf.add_argument("--max-records", type=int, default=50_000,
                    help="Per-window record cap; capped windows are reported as truncated")
    bf.add_argument("--db", default=str(DEFAULT_DB))
    bf.add_argument("--fixtures", action="store_true",
                    help="Filter the offline fixture files instead of calling the API")
    bf.add_argument("--fixtures-dir", default=None,
                    help="Fixture directory for --fixtures (default: tests/fixtures)")
    bf.add_argument("--force", action="store_true",
                    help="Reload windows that an earlier backfill already loaded")
    bf.add_argument("--fail-fast", action="store_true",
                    help="Stop at the first failed window")
    bf.add_argument("--plan", action="store_true",
                    help="Print the windows and their filters, then exit")
    bf.add_argument("--build", action="store_true",
                    help="Afterwards run silver, gold and the gold checks")
    bf.add_argument("--dq-gate", action="store_true",
                    help="With --build: gate each silver build on its DQ suite")
    bf.add_argument("--history", action="store_true",
                    help="Show the logged backfill windows instead of running")
    bf.add_argument("--json", action="store_true", help="Print the result as JSON")
    bf.add_argument("--backfill-id", default=None, help="Override the generated ID")

    from lakehouse.analysis import NOTEBOOKS

    ana = sub.add_parser("analysis", help="Run a SQL analysis notebook over gold, or "
                         "export it as a Jupyter notebook")
    ana.add_argument("notebook", choices=sorted(NOTEBOOKS), help="Notebook to run")
    ana.add_argument("--db", default=str(DEFAULT_DB))
    ana.add_argument("--out", default=None,
                     help="Write the Markdown report here instead of printing it")
    ana.add_argument("--json", action="store_true", help="Print the results as JSON")
    ana.add_argument("--no-sql", action="store_true", help="Leave the SQL out of the report")
    ana.add_argument("--max-rows", type=int, default=50, help="Rows shown per table")
    ana.add_argument("--ipynb", default=None, metavar="PATH",
                     help="Write the notebook as .ipynb (no database needed) and exit")
    ana.add_argument("--check", action="store_true",
                     help="With --ipynb: exit 1 if the file is stale instead of writing")
    seen: set[str] = set()
    for nb in NOTEBOOKS.values():
        for prm in nb.params:
            if prm.name not in seen:
                seen.add(prm.name)
                ana.add_argument("--" + prm.name.replace("_", "-"), type=int, default=None,
                                 dest=prm.name, help=f"{prm.help} (default: {prm.default})")

    gov = sub.add_parser("governance", help="Personal-data review, content scan, retention "
                         "and takedowns (docs/governance.md)")
    gov_sub = gov.add_subparsers(dest="action", required=True)
    g = gov_sub.add_parser("review", help="Fail when a source field or a risky-looking "
                           "column has no sensitivity class")
    g.add_argument("--db", default=str(DEFAULT_DB))
    g.add_argument("--json", action="store_true")
    g = gov_sub.add_parser("scan", help="Look for e-mail addresses, phone numbers and SSNs "
                           "in text columns (reports where, never the values)")
    g.add_argument("--db", default=str(DEFAULT_DB))
    g.add_argument("--json", action="store_true")
    g = gov_sub.add_parser("retention", help="Show (or --apply) what the retention policy "
                           "deletes")
    g.add_argument("--db", default=str(DEFAULT_DB))
    g.add_argument("--as-of", type=_parse_date, default=None,
                   help="Evaluate the policy on this date (YYYY-MM-DD; default: now)")
    g.add_argument("--apply", action="store_true", help="Delete the expired rows")
    g.add_argument("--json", action="store_true")
    g = gov_sub.add_parser("forget", help="Delete every stored version of records "
                           "(takedowns); then rebuild with `lakehouse silver "
                           "--full-refresh` and `lakehouse gold all`")
    g.add_argument("source")
    g.add_argument("keys", nargs="+", metavar="KEY")
    g.add_argument("--db", default=str(DEFAULT_DB))
    g.add_argument("--apply", action="store_true", help="Delete them")

    cat = sub.add_parser("catalog", help="The data catalog of a database: every table "
                         "with its description, row count, lineage and columns")
    cat.add_argument("table", nargs="?", help="Show one table in detail (schema.table)")
    cat.add_argument("--db", default=str(DEFAULT_DB))
    cat.add_argument("--layer", choices=["bronze", "reference", "silver", "gold", "ops",
                                         "quality"], help="Only this layer")
    cat.add_argument("--json", action="store_true", help="Print the catalog as JSON")
    cat.add_argument("--comment", action="store_true",
                     help="Store the descriptions in the database as table and column "
                     "comments (opens it for writing)")

    met = sub.add_parser("metrics", help="KPIs from the semantic metrics layer, for a "
                         "period and broken down by dimensions (see docs/kpis.md)")
    met.add_argument("metric", nargs="*", help="Metric ids (default: every metric that "
                     "supports the --by and period options given)")
    met.add_argument("--db", default=str(DEFAULT_DB))
    met.add_argument("--by", action="append", default=[], metavar="DIM",
                     help="Break down by this dimension (repeatable)")
    met.add_argument("--from", dest="start", type=_iso_date, default=None, metavar="DATE",
                     help="First day of the period (YYYY-MM-DD)")
    met.add_argument("--to", dest="end", type=_iso_date, default=None, metavar="DATE",
                     help="Last day of the period (YYYY-MM-DD, inclusive)")
    met.add_argument("--json", action="store_true", help="Print the results as JSON")
    met.add_argument("--sql", action="store_true", help="Print the SQL instead of running it")
    met.add_argument("--list", action="store_true",
                     help="List the metrics and their dimensions, then exit")

    dash = sub.add_parser("dashboard", help="Write a static HTML dashboard of the gold "
                          "layer, pipeline runs and data quality")
    dash.add_argument("--db", default=str(DEFAULT_DB))
    dash.add_argument("--out", default="data/reports/dashboard.html",
                      help="Output HTML path (default: %(default)s)")
    dash.add_argument("--title", default="Illinois open data lakehouse", help="Page title")

    spk = sub.add_parser(
        "spark", help="Build a silver table with PySpark from a bronze Parquet export")
    spk.add_argument("table", choices=["crimes"], help="Silver table to build")
    spk.add_argument("--export", default=str(DEFAULT_EXPORT_DIR),
                     help="Directory written by `lakehouse export` (default: %(default)s)")
    spk.add_argument("--out", default=None,
                     help="Write the table as Parquet here (default: data/spark/silver/<table>)")
    spk.add_argument("--compare-db", default=None, metavar="DB",
                     help="Check the result row by row against DuckDB's typing of this "
                     "database's bronze")
    spk.add_argument("--master", default="local[*]", help="Spark master (default: local[*])")
    spk.add_argument("--json", action="store_true", help="Print the result as JSON")

    prof = sub.add_parser("profiles", help="List config profiles or show one, resolved")
    prof.add_argument("name", nargs="?", help="Profile to show (default: list them)")
    prof.add_argument("--json", action="store_true", help="Print as JSON")

    gold = sub.add_parser("gold", help="Build gold-layer tables")
    gold.add_argument(
        "what",
        choices=["dates", "locations", "crime-types", "crimes", "requests", "taxi",
                 "aggregates", "all"],
        help="dates: gold.dim_date + gold.dim_time; locations: community area, district, "
        "ward and combined location dimensions; crime-types: gold.dim_crime_type; "
        "crimes: gold.fact_crime_incidents; requests: gold.fact_service_requests (311); "
        "taxi: gold.fact_taxi_trips; aggregates: gold.agg_* summary tables (facts must "
        "exist); "
        "all: every dimension, then the facts",
    )
    gold.add_argument("--db", default=str(DEFAULT_DB))
    gold.add_argument("--start", default=None, help="dim_date first day (default 2001-01-01)")
    gold.add_argument("--end", default=None, help="dim_date last day (default: end of next year)")

    return parser


def main(argv: list[str] | None = None) -> int:
    from lakehouse import profiles

    parser = build_parser()
    profile, profile_error = None, None
    name = profiles.selected(argv)
    if name:
        try:
            profile = profiles.resolve(name)
            profiles.apply(profile, parser)
        except profiles.ProfileError as exc:
            profile, profile_error = None, exc
    args = parser.parse_args(argv)
    configure_logging(level=args.log_level.upper(), json_output=args.log_json)
    if profile_error is not None:
        log.error("%s", profile_error)
        return 1
    if profile is not None:
        log.info("Using profile %s (%s)", profile.name, profile.path,
                 extra={"profile": profile.name})
    if args.command == "profiles":
        return _profiles(args, parser)
    if args.command == "spark":
        return _spark(args)
    if args.command == "analysis":
        return _analysis(args)
    if args.command == "dashboard":
        return _dashboard(args)
    if args.command == "metrics":
        return _metrics(args)
    if args.command == "catalog":
        return _catalog(args)
    sources = load_sources(profile.sources_path()) if profile and profile.sources_file \
        else load_sources()
    if args.command == "governance":
        return _governance(args, sources)

    if args.command == "sources":
        for name, src in sources.items():
            print(f"{name:<24} {src.endpoint}  — {src.description}")
        return 0

    if args.command == "dedupe":
        return _dedupe(args.source, args.db, args.dry_run)

    if args.command == "schema":
        return _schema(args)

    if args.command == "drift":
        return _drift(args)

    if args.command == "export":
        return _export(args)

    if args.command == "geo":
        return _geo(args)

    if args.command == "seed":
        store = BronzeStore(args.db)
        try:
            results = load_all(store, force=args.force)
        except SeedError as exc:
            log.error("Seed validation failed: %s", exc)
            return 1
        finally:
            store.close()
        for r in results:
            state = "loaded" if r.loaded else "unchanged"
            print(f"{r.table}: {r.rows} rows ({state}, sha256 {r.checksum[:12]})")
            if r.history and r.history.touched:
                h = r.history
                print(
                    f"  history {h.table}: {h.inserted} new, {h.changed} changed, "
                    f"{h.closed} closed, {h.reopened} reopened"
                )
        return 0

    if args.command == "silver":
        return _silver(args)

    if args.command == "dq":
        return _dq(args)

    if args.command == "run":
        return _run(args, sources)

    if args.command == "backfill":
        return _backfill(args, sources)

    if args.command == "runs":
        return _runs(args)

    if args.command == "gold" and args.what in ("crimes", "requests", "taxi", "aggregates", "all"):
        from lakehouse.gold import aggregates, facts
        from lakehouse.gold.build import build_all
        from lakehouse.silver.typing import MissingInputError

        store = BronzeStore(args.db)
        try:
            if args.what != "all":
                builders = {
                    "crimes": {"fact_crime_incidents": facts.build_fact_crime_incidents},
                    "requests": {"fact_service_requests": facts.build_fact_service_requests},
                    "taxi": {"fact_taxi_trips": facts.build_fact_taxi_trips},
                    "aggregates": {
                        "agg_daily_crime_by_community_area":
                            aggregates.build_daily_crime_by_community_area,
                        "agg_311_sla_by_department": aggregates.build_311_sla_by_department,
                    },
                }[args.what]
                try:
                    results = {name: build(store.con) for name, build in builders.items()}
                except MissingInputError as exc:
                    log.error("%s", exc)
                    return 1
                skipped = {}
            else:
                built = build_all(store.con)
                results, skipped = built.results, built.skipped
        finally:
            store.close()
        for name, res in results.items():
            if name == "dates":
                print(f"gold.dim_date: {res[0].rows} rows; gold.dim_time: {res[1].rows} rows")
            elif name == "locations":
                print(", ".join(f"{t}: {n} rows" for t, n in res.rows.items()))
            elif name == "crime_types":
                print(f"gold.dim_crime_type: {res.rows} rows")
            elif name.startswith("agg_"):
                print(f"{res.table}: {res.rows} rows from {res.source_rows} fact rows")
            else:
                print(f"{res.table}: {res.rows} rows")
                moved = {k: v for k, v in res.remapped.items() if v}
                if moved:
                    print(f"  keys not in their dimension, set to unknown: {moved}")
                unk = {k: v for k, v in res.unknown.items() if v}
                if unk:
                    print(f"  rows on unknown members: {unk}")
        for name, reason in skipped.items():
            print(f"[skipped] {name}: {reason}")
        return 0  # missing inputs are skips (like `lakehouse silver`), not failures

    if args.command == "gold" and args.what == "crime-types":
        from lakehouse.gold.crime_types import build_crime_types
        from lakehouse.silver.typing import MissingInputError

        store = BronzeStore(args.db)
        try:
            res = build_crime_types(store.con)
        except MissingInputError as exc:
            log.error("%s", exc)
            return 1
        finally:
            store.close()
        cats = ", ".join(f"{k}={v}" for k, v in res.categories.items())
        print(f"gold.dim_crime_type: {res.rows} rows ({cats})")
        if res.missing_fbi_code:
            print(f"  {res.missing_fbi_code} crime type(s) without an FBI code")
        if res.unknown_fbi_codes:
            print(f"  FBI codes not in the mapping: {', '.join(res.unknown_fbi_codes)}")
        return 0

    if args.command == "gold" and args.what == "locations":
        from lakehouse.gold.locations import build_locations
        from lakehouse.silver.typing import MissingInputError

        store = BronzeStore(args.db)
        try:
            res = build_locations(store.con)
        except MissingInputError as exc:
            log.error("%s", exc)
            return 1
        finally:
            store.close()
        for table, n in res.rows.items():
            print(f"{table}: {n} rows")
        print(f"  from: {', '.join(res.sources) or 'no silver tables yet'}")
        if res.unseeded_districts:
            print(f"  districts in silver but not in the seed: {res.unseeded_districts}")
        return 0

    if args.command == "gold":
        from datetime import date

        from lakehouse.gold.dates import DEFAULT_START, build_dim_date, build_dim_time

        store = BronzeStore(args.db)
        try:
            start = date.fromisoformat(args.start) if args.start else DEFAULT_START
            end = date.fromisoformat(args.end) if args.end else None
            d = build_dim_date(store.con, start, end)
            t = build_dim_time(store.con)
        except ValueError as exc:
            log.error("%s", exc)
            return 1
        finally:
            store.close()
        print(f"{d.table}: {d.rows} rows ({d.start} .. {d.end}, plus unknown member)")
        print(f"{t.table}: {t.rows} rows (one per minute, plus unknown member)")
        return 0

    if args.command == "fixtures":
        from lakehouse.fixtures import DEFAULT_FIXTURES, load_fixtures

        store = BronzeStore(args.db)
        try:
            written = load_fixtures(store, args.dir or DEFAULT_FIXTURES, sources)
            seeded = [] if args.no_seed else load_all(store)
        except (OSError, ValueError) as exc:
            log.error("%s", exc)
            return 1
        finally:
            store.close()
        for name, n in written.items():
            print(f"bronze.{name}: {n} fixture records")
        for r in seeded:
            print(f"{r.table}: {r.rows} rows")
        return 0

    if args.command == "profile":
        import json

        from lakehouse.quality.profile import format_profile, profile_table

        store = BronzeStore(args.db)
        try:
            result = profile_table(store.con, args.table, args.columns, args.top, args.sample)
        except ValueError as exc:
            log.error("%s", exc)
            return 1
        finally:
            store.close()
        print(json.dumps(result.to_dict(), indent=2, default=str) if args.json
              else format_profile(result))
        return 0

    if args.command == "anomalies":
        return _anomalies(args)

    if args.command == "checks":
        return _checks(args, sources)

    if args.command == "freshness":
        return _freshness(args, sources)

    if args.command == "docs":
        if args.what == "erd":
            from lakehouse.gold import erd as generator
        elif args.what == "kpis":
            from lakehouse import metrics as generator
        elif args.what == "catalog":
            from lakehouse import catalog as generator
        elif args.what == "governance":
            from lakehouse import governance as generator
        elif args.what == "writeup":
            from lakehouse import writeup as generator
        else:
            from lakehouse.silver import dictionary as generator

        path = args.out or generator.DEFAULT_PATH
        if args.check:
            if generator.check(path):
                print(f"{path} is up to date")
                return 0
            print(f"{path} is stale; run `lakehouse docs {args.what}`")
            return 1
        print(f"wrote {generator.write(path)}")
        return 0

    if args.command == "status":
        store = BronzeStore(args.db)
        try:
            report = collect_status(store, sources, stale_hours=args.stale_hours)
        finally:
            store.close()
        print(status_json(report) if args.json else format_status(report))
        return 0

    if args.source not in sources:
        parser.error(f"Unknown source '{args.source}'. Try: {', '.join(sources)}")
    src = sources[args.source]

    with run_context(args.run_id) as run_id:
        t0 = time.monotonic()
        store = BronzeStore(args.db)
        since = None if args.full else store.last_watermark(src.name)
        log.info(
            "Ingestion started for %s",
            src.name,
            extra={"source": src.name, "since": since, "max_records": args.max_records},
        )
        try:
            client = SocrataClient(app_token=os.getenv("SOCRATA_APP_TOKEN"))
            n = store.write(
                src.name,
                client.fetch(src, since=since, max_records=args.max_records),
                primary_key=src.primary_key,
                incremental_column=src.incremental_column,
                run_id=run_id,
                request_stats=getattr(client, "stats", None),
            )
            drift_report = store.last_drift
        except Exception:
            log.exception("Ingestion failed for %s", src.name, extra={"source": src.name})
            return 1
        finally:
            store.close()
        log.info(
            "Ingestion finished for %s",
            src.name,
            extra={
                "source": src.name,
                "records": n,
                "duration_s": round(time.monotonic() - t0, 3),
            },
        )
        if args.fail_on_drift and drift_report and drift_report.at_least(args.fail_on_drift):
            log.error(
                "Schema drift for %s reached '%s'; failing as requested",
                src.name,
                drift_report.severity,
                extra={"source": src.name, "drift_severity": drift_report.severity},
            )
            return 2
    return 0


def _dedupe(source: str, db: str, dry_run: bool) -> int:
    store = BronzeStore(db)
    try:
        exists = store.con.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = 'bronze' AND table_name = ?",
            [source],
        ).fetchone()[0]
        if not exists:
            log.error("No bronze table for source '%s'", source, extra={"source": source})
            return 1
        stats = store.dedupe_stats(source)
        print(
            f"bronze.{source}: {stats.rows} rows, {stats.keys} keys, "
            f"{stats.duplicates} superseded"
        )
        if not dry_run and stats.duplicates:
            removed = store.compact(source)
            print(f"Removed {removed} superseded rows")
    finally:
        store.close()
    return 0


def _schema(args: argparse.Namespace) -> int:
    store = BronzeStore(args.db)
    try:
        if args.history:
            history = store.schema_history(args.source)
            for snap in history:
                print(
                    f"{snap.captured_at}  run={snap.run_id or '-'}  records={snap.record_count}"
                    f"  fields={len(snap.fields)}  fingerprint={snap.fingerprint}"
                )
            snap = history[-1] if history else None
        else:
            snap = store.schema_snapshot(args.source, args.run_id)
            if snap is not None:
                print(snap.to_json() if args.json else format_schema(snap))
    finally:
        store.close()
    if snap is None:
        log.error(
            "No schema snapshot for '%s'%s",
            args.source,
            f" run {args.run_id}" if args.run_id else "",
            extra={"source": args.source},
        )
        return 1
    return 0


def _drift(args: argparse.Namespace) -> int:
    store = BronzeStore(args.db)
    try:
        if args.history:
            events = store.drift_history(args.source)
            for e in events:
                types = f" {e['old_type'] or '-'} -> {e['new_type'] or '-'}"
                print(
                    f"{e['detected_at']}  {e['old_run_id']} -> {e['new_run_id']}  "
                    f"[{e['severity']}] {e['kind']} {e['field']}{types}"
                )
            if not events:
                print(f"no drift recorded for {args.source}")
            return 0
        history = store.schema_history(args.source)
    finally:
        store.close()

    by_run = {s.run_id: s for s in history}
    for run in (args.from_run, args.to_run):
        if run is not None and run not in by_run:
            log.error("No schema snapshot for run '%s'", run, extra={"source": args.source})
            return 1
    new = by_run[args.to_run] if args.to_run else (history[-1] if history else None)
    if args.from_run:
        old = by_run[args.from_run]
    else:
        earlier = history[: history.index(new)] if new is not None else []
        old = earlier[-1] if earlier else None
    if old is None or new is None:
        log.error(
            "Need two schema snapshots of '%s' to compare",
            args.source,
            extra={"source": args.source},
        )
        return 1

    report = compare(old, new)
    print(report.to_json() if args.json else report.format())
    if args.fail_on and report.at_least(args.fail_on):
        return 2
    return 0


def _export(args: argparse.Namespace) -> int:
    store = BronzeStore(args.db)
    try:
        if args.source:
            results = [export_source(store, args.source, args.out, args.latest)]
        else:
            results = export_all(store, args.out, args.latest)
    except ValueError as exc:
        log.error("%s", exc, extra={"source": args.source})
        return 1
    finally:
        store.close()
    for r in results:
        print(f"{r.source}: {r.rows} rows in {len(r.partitions)} partitions -> {r.path}")
    if not results:
        print("no bronze tables to export")
    return 0


def _geo(args: argparse.Namespace) -> int:
    try:
        areas = (
            silver_geo.load_areas(args.areas, args.area_property) if args.areas else None
        )
    except (OSError, ValueError) as exc:
        log.error("Cannot load community areas: %s", exc)
        return 1
    store = BronzeStore(args.db)
    try:
        result = silver_geo.clean_table(store.con, f"silver.{args.table}", areas)
    except ValueError as exc:
        log.error("%s", exc, extra={"table": args.table})
        return 1
    finally:
        store.close()
    _print_geo(result, areas is not None)
    return 0


def _print_build(result: BuildResult) -> None:
    print(f"{result.table}: {result.rows} rows from {result.source}")
    if result.mode == "incremental":
        print(f"  incremental: {result.processed} rows processed")
    elif result.full_reason:
        print(f"  full build ({result.full_reason})")
    for col, n in sorted(result.cast_failures.items()):
        print(f"  cast failures: {col}={n}")
    for check, n in sorted(result.quality.items()):
        if n:
            print(f"  quality: {check}={n}")


def _print_geo(result: silver_geo.GeoResult, with_areas: bool) -> None:
    print(f"{result.table}: {result.rows} rows")
    for point, counts in result.status_counts.items():
        summary = ", ".join(f"{s}={n}" for s, n in counts.items() if n)
        print(f"  {point}: {summary or 'no rows'}")
    for point in result.mismatches:
        print(
            f"  {point}: community area filled={result.filled[point]} "
            f"mismatched={result.mismatches[point]} unmatched={result.unmatched[point]}"
        )
    if not with_areas:
        print("  (no --areas given: community-area lookup skipped)")


def _alert_sinks(args: argparse.Namespace):
    """The configured alert sinks, or None (and an error logged) if misconfigured."""
    from lakehouse.alerts import build_sinks

    if args.no_alerts:
        return []
    try:
        return build_sinks(webhooks=args.alert_webhook, webhook_format=args.alert_format,
                           files=args.alert_file, github=args.alert_github)
    except ValueError as exc:
        log.error("Alert configuration: %s", exc)
        return None


def _send_alerts(db: str, alerts, sinks) -> None:
    import duckdb

    from lakehouse.alerts import dispatch, record_alerts

    if not alerts or not sinks:
        return
    sent = dispatch(alerts, sinks)
    if db == ":memory:":
        return
    store = BronzeStore(db)
    try:
        record_alerts(store.con, sent)
    except duckdb.Error:
        log.exception("Could not record alerts")
    finally:
        store.close()


def _run(args: argparse.Namespace, sources) -> int:
    import json
    from pathlib import Path

    from lakehouse.orchestration.dag import DagError, RetryPolicy
    from lakehouse.orchestration.pipeline import (
        DEFAULT_INGEST_RETRY,
        PipelineOptions,
        build_pipeline,
        describe,
        markdown_summary,
        run_pipeline,
    )

    names = args.sources or list(sources)
    unknown = [n for n in names if n not in sources]
    if unknown:
        log.error("Unknown source(s) %s. Try: %s", unknown, ", ".join(sources))
        return 1
    fixtures_dir = None
    if args.fixtures:
        from lakehouse.fixtures import DEFAULT_FIXTURES

        fixtures_dir = args.fixtures_dir or DEFAULT_FIXTURES
    try:
        retry = RetryPolicy(max_attempts=args.ingest_retries, delay_s=args.retry_delay,
                            backoff=DEFAULT_INGEST_RETRY.backoff,
                            retry_on=DEFAULT_INGEST_RETRY.retry_on)
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    opts = PipelineOptions(
        sources={n: sources[n] for n in names},
        fixtures_dir=fixtures_dir,
        max_records=args.max_records,
        full_refresh=args.full_refresh,
        dq_gate=args.dq_gate,
        gold=not args.no_gold,
        gold_checks=not (args.no_gold or args.no_checks),
        ingest_retry=retry,
        client_factory=lambda: SocrataClient(app_token=os.getenv("SOCRATA_APP_TOKEN")),
    )
    if args.plan:
        store = BronzeStore(":memory:")
        try:
            dag = build_pipeline(store, opts)
            levels = dag.levels(args.select, args.with_upstream)
        except DagError as exc:
            log.error("%s", exc)
            return 1
        finally:
            store.close()
        for i, level in enumerate(levels, 1):
            for name in level:
                deps = dag.steps[name].depends_on
                after = f"  (after {', '.join(deps)})" if deps else ""
                print(f"{i}. {name}: {dag.steps[name].description}{after}")
        return 0
    sinks = _alert_sinks(args)
    if sinks is None:
        return 1
    try:
        result = run_pipeline(args.db, opts, select=args.select,
                              with_upstream=args.with_upstream, fail_fast=args.fail_fast,
                              run_id=args.run_id, record=not args.no_record,
                              trigger=args.trigger)
    except DagError as exc:
        log.error("%s", exc)
        return 1
    from lakehouse.alerts import from_pipeline_run

    _send_alerts(args.db, from_pipeline_run(result), sinks)
    payload = json.dumps({"run_id": result.run_id, "ok": result.ok,
                          "duration_s": result.duration_s,
                          "steps": [s.to_dict() for s in result.steps]}, indent=2)
    if args.json_out:
        Path(args.json_out).write_text(payload + "\n")
    if args.summary:
        with open(args.summary, "a", encoding="utf-8") as fh:
            fh.write(markdown_summary(result))
    if args.json:
        print(payload)
    else:
        print(f"run {result.run_id}")
        for s in result.steps:
            tries = f", {s.attempts} attempts" if s.attempts > 1 else ""
            if s.status == "success":
                detail = describe(s.name, s.result)
            else:
                detail = s.error or ""
            print(f"  [{s.status}] {s.name} ({s.duration_s:.2f}s{tries}) {detail}".rstrip())
        print(f"{result.summary()} in {result.duration_s:.2f}s"
              + ("" if result.ok else " (FAILED)"))
    return 0 if result.ok else 1


def _analysis(args: argparse.Namespace) -> int:
    import json
    from pathlib import Path

    import duckdb

    from lakehouse.analysis import NOTEBOOKS
    from lakehouse.analysis import notebook as nbk

    nb = NOTEBOOKS[args.notebook]
    if args.ipynb:
        path = Path(args.ipynb)
        content = nbk.to_ipynb(nb)
        if args.check:
            if not path.exists() or path.read_text() != content:
                print(f"{path} is stale; run `lakehouse analysis {nb.name} --ipynb {path}`")
                return 1
            print(f"{path} is up to date")
            return 0
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        print(f"wrote {path}")
        return 0
    if args.check:
        log.error("--check needs --ipynb")
        return 2
    own = {prm.name for prm in nb.params}
    foreign = sorted(prm.name for other in NOTEBOOKS.values() for prm in other.params
                     if prm.name not in own and getattr(args, prm.name, None) is not None)
    if foreign:
        log.error("%s does not take %s", nb.name,
                  ", ".join("--" + n.replace("_", "-") for n in dict.fromkeys(foreign)))
        return 2
    try:
        params = nb.resolve(nbk.params_from_args(nb, vars(args)))
    except ValueError as exc:
        log.error("%s", exc)
        return 2
    if not Path(args.db).exists():
        log.error("No database at %s; run `lakehouse run` first", args.db)
        return 1
    con = duckdb.connect(args.db, read_only=True)
    try:
        run = nbk.execute(nb, con, params)
    except nbk.MissingTableError as exc:
        log.error("%s", exc)
        return 1
    finally:
        con.close()
    if args.json:
        payload = {"notebook": nb.name, "params": run.params,
                   "results": {k: r.as_dicts() for k, r in run.results.items()}}
        print(json.dumps(payload, indent=2, default=str))
        return 0
    report = nbk.to_markdown(run, show_sql=not args.no_sql, max_rows=args.max_rows)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(report)
        print(f"wrote {args.out}")
    else:
        print(report, end="")
    return 0


def _iso_date(text: str):
    from datetime import date

    try:
        return date.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a date (YYYY-MM-DD): {text!r}") from None


def _parse_date(text: str):
    from datetime import datetime

    try:
        return datetime.strptime(text, "%Y-%m-%d")
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not a date (YYYY-MM-DD): {text}") from exc


def _governance(args: argparse.Namespace, sources: dict) -> int:
    import json
    from datetime import datetime, timezone
    from pathlib import Path

    import duckdb

    from lakehouse import catalog, governance

    if not Path(args.db).exists():
        log.error("No database at %s; run `lakehouse run` first", args.db)
        return 1
    writes = args.action in ("retention", "forget") and args.apply
    con = duckdb.connect(args.db, read_only=not writes)
    try:
        if args.action == "review":
            entries = catalog.collect()
            fields = governance.unreviewed_fields(con)
            columns = governance.unreviewed_columns(entries)
            if args.json:
                print(json.dumps({"unreviewed_fields": fields,
                                  "unreviewed_columns": columns}, indent=2))
            else:
                for source, names in fields.items():
                    print(f"{source}: unreviewed fields {', '.join(names)}")
                for name in columns:
                    print(f"{name}: risky-looking column without a class")
                if not fields and not columns:
                    print("every source field and column is classified")
            return 1 if fields or columns else 0
        if args.action == "scan":
            findings = governance.scan(con)
            if args.json:
                print(json.dumps([f.__dict__ for f in findings], indent=2))
            elif findings:
                for f in findings:
                    print(f"{f.table}.{f.column}: {f.rows} rows look like {f.pattern} "
                          f"(e.g. {', '.join(f.keys)})")
            else:
                print("no e-mail addresses, phone numbers or SSNs found")
            return 1 if findings else 0
        if args.action == "retention":
            as_of = args.as_of or datetime.now(timezone.utc).replace(tzinfo=None)
            if args.apply:
                actions = governance.apply(con, as_of)
                fields = {}
            else:
                actions = governance.plan(con, as_of)
                fields = governance.minimise(con)
            if args.json:
                print(json.dumps({"as_of": as_of.isoformat(), "applied": args.apply,
                                  "tables": [{**a.__dict__, "cutoff": str(a.cutoff)}
                                             for a in actions],
                                  "payloads_to_minimise": fields}, indent=2))
                return 0
            verb = "deleted" if args.apply else "to delete"
            for a in actions:
                rows = "row" if a.rows == 1 else "rows"
                print(f"{a.table:<32} {a.rows:>8,} {rows} {verb} (older than "
                      f"{a.cutoff:%Y-%m-%d})")
            for source, n in fields.items():
                if n:
                    print(f"bronze.{source}: {n:,} payloads hold fields that are never "
                          "stored; --apply removes them")
            if not args.apply:
                print("dry run; --apply deletes")
            return 0
        if args.source not in sources:
            log.error("Unknown source '%s'. Try: %s", args.source, ", ".join(sources))
            return 2
        n = governance.forget(con, args.source, args.keys, apply=args.apply)
        if args.apply:
            print(f"deleted {n} stored versions from bronze.{args.source}; run "
                  "`lakehouse silver --full-refresh` and `lakehouse gold all` to remove "
                  "them from silver and gold")
        else:
            print(f"{n} stored versions in bronze.{args.source}; --apply deletes them")
        return 0
    finally:
        con.close()


def _catalog(args: argparse.Namespace) -> int:
    import json
    from pathlib import Path

    import duckdb

    from lakehouse import catalog

    if not Path(args.db).exists():
        log.error("No database at %s; run `lakehouse run` first", args.db)
        return 1
    entries = catalog.collect()
    if args.table and args.table not in {e.name for e in entries}:
        log.error("%s is not in the catalog; see `lakehouse catalog`", args.table)
        return 2
    con = duckdb.connect(args.db, read_only=not args.comment)
    try:
        state = catalog.live(con, entries)
        written = catalog.apply_comments(con, state.present) if args.comment else 0
    finally:
        con.close()
    for name in state.uncatalogued:
        log.warning("%s is in the database but not in the catalog", name,
                    extra={"table": name})
    shown = [e for e in state.present
             if (not args.layer or e.layer == args.layer)
             and (not args.table or e.name == args.table)]
    if args.table and not shown:
        log.error("%s is not built in %s", args.table, args.db)
        return 1
    if args.json:
        payload = {"tables": [catalog.to_dict(e) for e in shown],
                   "missing": state.missing, "uncatalogued": state.uncatalogued}
        if args.comment:
            payload["comments_written"] = written
        print(json.dumps(payload, indent=2, default=str))
        return 0
    if args.table:
        e = shown[0]
        print(f"{e.name} ({e.kind}, {e.rows:,} rows)\n{e.description}\n")
        for label, value in (
                ("Grain", ", ".join(e.grain)), ("Comes from", e.origin),
                ("Built from", ", ".join(e.upstream)),
                ("Keys into", ", ".join(f"{c} -> {t}" for c, t in e.references)),
                ("Feeds", ", ".join(sorted(e.downstream))),
                ("Checks", str(e.checks) if e.checks else ""),
                ("KPIs", ", ".join(e.kpis)), ("Docs", e.doc and f"docs/{e.doc}")):
            if value:
                print(f"{label + ':':<12} {value}")
        print()
        width = max(len(c.name) for c in e.columns)
        types = max(len(c.type) for c in e.columns)
        for c in e.columns:
            print(f"  {c.name:<{width}}  {c.type:<{types}}  {c.description}")
        return 0
    width = max((len(e.name) for e in shown), default=0)
    for e in shown:
        desc = e.description if len(e.description) <= 70 else e.description[:69] + "…"
        print(f"{e.name:<{width}}  {e.rows:>10,}  {desc}")
    if state.missing and not args.layer:
        print(f"\nNot built yet: {', '.join(state.missing)}")
    if args.comment:
        print(f"\nwrote {written} comments")
    return 0


def _metrics(args: argparse.Namespace) -> int:
    import json
    from pathlib import Path

    import duckdb

    from lakehouse import metrics

    if args.list:
        for m in metrics.METRICS.values():
            window = "" if m.periodic else f" (last {metrics.RUN_WINDOW} runs)" \
                if m.source == "ops.pipeline_runs" else " (latest results)"
            print(f"{m.id:<28} {m.unit:<14} {m.direction:<8} {m.title}{window}")
            print(f"{'':<28} by: {', '.join(m.dimensions)}")
        return 0
    unknown = [i for i in args.metric if i not in metrics.METRICS]
    if unknown:
        log.error("unknown metric %s; see `lakehouse metrics --list`", ", ".join(unknown))
        return 2
    if args.start and args.end and args.start > args.end:
        log.error("--from %s is after --to %s", args.start, args.end)
        return 2
    periodic = bool(args.start or args.end)
    if args.metric:
        chosen = [metrics.get(i) for i in args.metric]
        for m in chosen:
            bad = [d for d in args.by if d not in m.dimensions]
            if bad:
                log.error("%s cannot be broken down by %s; it has %s", m.id, ", ".join(bad),
                          ", ".join(m.dimensions))
                return 2
            if periodic and not m.periodic:
                log.error("%s is not measured over a date range", m.id)
                return 2
    else:
        chosen = [m for m in metrics.METRICS.values()
                  if set(args.by) <= set(m.dimensions) and (m.periodic or not periodic)]
        if not chosen:
            log.error("no metric can be broken down by %s", ", ".join(args.by))
            return 2
    if args.sql:
        for m in chosen:
            print(f"-- {m.id}: {m.title}")
            print(m.sql(args.by, args.start, args.end))
        return 0
    if not Path(args.db).exists():
        log.error("No database at %s; run `lakehouse run` first", args.db)
        return 1
    con = duckdb.connect(args.db, read_only=True)
    results: dict[str, list[dict] | None] = {}
    try:
        for m in chosen:
            try:
                results[m.id] = (metrics.query(con, m.id, args.by, args.start, args.end)
                                 if metrics.available(con, m.id) else None)
            except duckdb.CatalogException:
                results[m.id] = None
    finally:
        con.close()
    for metric_id, rows in results.items():
        if rows is None:
            log.warning("%s: not available (its tables are missing)", metric_id,
                        extra={"metric": metric_id})
    if args.json:
        payload = {"period": {"from": args.start and args.start.isoformat(),
                              "to": args.end and args.end.isoformat()},
                   "by": args.by,
                   "metrics": {i: {"title": metrics.get(i).title,
                                   "unit": metrics.get(i).unit, "rows": rows}
                               for i, rows in results.items()}}
        print(json.dumps(payload, indent=2, default=str))
        return 0
    if args.start or args.end:
        print(f"Period: {args.start or 'start'} to {args.end or 'end'}\n")
    if not args.by:
        width = max(len(m.title) for m in chosen)
        for m in chosen:
            rows = results[m.id]
            shown = "not available" if rows is None else metrics.format_value(
                m.id, rows[0]["value"])
            print(f"{m.title:<{width}}  {shown:>14}  {m.id}")
        return 0
    for m in chosen:
        rows = results[m.id]
        print(f"{m.title} ({m.id})")
        if rows is None:
            print("  not available\n")
            continue
        if not rows:
            print("  no rows\n")
            continue
        labels = [" / ".join(str(r[d]) for d in args.by) for r in rows]
        width = max(len(label) for label in labels)
        for label, r in zip(labels, rows, strict=True):
            print(f"  {label:<{width}}  {metrics.format_value(m.id, r['value']):>14}")
        print()
    return 0


def _dashboard(args: argparse.Namespace) -> int:
    from pathlib import Path

    import duckdb

    from lakehouse import dashboard

    if not Path(args.db).exists():
        log.error("No database at %s; run `lakehouse run` first", args.db)
        return 1
    con = duckdb.connect(args.db, read_only=True)
    try:
        html, sections = dashboard.build(con, title=args.title)
    finally:
        con.close()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(html)
    for name, section in sections.items():
        if section.missing:
            log.warning("dashboard: %s section left empty: %s", name, section.missing,
                        extra={"notebook": name})
    print(f"wrote {out}")
    return 0


def _spark(args: argparse.Namespace) -> int:
    import json
    from pathlib import Path

    try:
        from lakehouse.spark import require_pyspark

        require_pyspark()
    except ImportError as exc:
        log.error("%s", exc)
        return 1
    from lakehouse.spark import crimes
    from lakehouse.spark.compare import compare_with_reference
    from lakehouse.spark.session import get_spark

    out = Path(args.out) if args.out else Path("data") / "spark" / "silver" / args.table
    spark = get_spark(master=args.master)
    try:
        result = crimes.build(spark, args.export, out)
        comparison = None
        if args.compare_db:
            frame = spark.read.parquet(str(out)).orderBy("record_key")
            comparison = compare_with_reference(frame, args.compare_db, crimes.SOURCE,
                                                crimes.TABLE, crimes.COLUMNS)
    except FileNotFoundError as exc:
        log.error("%s", exc)
        return 1
    if args.json:
        payload = {"table": result.table, "rows": result.rows, "output": str(out),
                   "cast_failures": result.cast_failures}
        if comparison is not None:
            payload["comparison"] = {
                "identical": comparison.identical, "summary": comparison.summary(),
                "only_in_duckdb": comparison.only_in_duckdb,
                "only_in_spark": comparison.only_in_spark,
                "mismatches": [list(map(str, m)) for m in comparison.mismatches[:50]]}
        print(json.dumps(payload, indent=2))
    else:
        fails = sum(result.cast_failures.values())
        print(f"{result.table}: {result.rows} rows, {fails} cast failures -> {out}")
        if comparison is not None:
            print(comparison.summary())
            for key, col, duck, spk in comparison.mismatches[:20]:
                print(f"  {key} {col}: duckdb={duck!r} spark={spk!r}")
    return 0 if comparison is None or comparison.identical else 1


def _profiles(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    import json

    from lakehouse import profiles

    try:
        if not args.name:
            names = profiles.load_profiles()
            if args.json:
                print(json.dumps({n: s.get("description", "") for n, s in names.items()},
                                 indent=2))
                return 0
            for n, spec in names.items():
                parent = f" (extends {spec['extends']})" if spec.get("extends") else ""
                print(f"{n:<10} {spec.get('description', '')}{parent}")
            return 0
        profile = profiles.resolve(args.name)
        effective = profiles.command_defaults(profile, build_parser())
    except profiles.ProfileError as exc:
        log.error("%s", exc)
        return 1
    if args.json:
        print(json.dumps({**profile.to_dict(), "effective": effective}, indent=2))
        return 0
    print(f"profile {profile.name}: {profile.description}")
    if len(profile.chain) > 1:
        print(f"  extends: {' -> '.join(profile.chain[1:])}")
    for key in ("log_level", "log_json", "sources_file"):
        if getattr(profile, key) is not None:
            print(f"  {key}: {getattr(profile, key)}")
    for cmd in sorted(effective):
        opts = ", ".join(f"{k}={v}" for k, v in sorted(effective[cmd].items()))
        print(f"  {cmd}: {opts}")
    return 0


def _fmt_s(value) -> str:
    return "-" if value is None else f"{value:.2f}s"


def _runs(args: argparse.Namespace) -> int:
    import json

    from lakehouse.orchestration.history import run_history, run_stats, run_steps, step_stats

    if args.limit < 1 or args.last < 1:
        log.error("--limit and --last must be at least 1")
        return 1
    store = BronzeStore(args.db)
    try:
        con = store.con
        if args.run_id:
            steps = run_steps(con, args.run_id)
            if not steps:
                log.error("No recorded run %r", args.run_id)
                return 1
            if args.json:
                print(json.dumps(steps, indent=2, default=str))
                return 0
            print(f"run {args.run_id}")
            for st in steps:
                tries = f", {st['attempts']} attempts" if st["attempts"] > 1 else ""
                err = f" {st['error']}" if st["error"] else ""
                print(f"  [{st['status']}] {st['step']} "
                      f"({_fmt_s(st['duration_s'])}{tries}){err}")
            return 0
        if args.stats:
            overall = run_stats(con, last=args.last, pipeline=args.pipeline)
            steps = step_stats(con, last=args.last, pipeline=args.pipeline,
                               slow_factor=args.slow_factor)
            if args.json:
                print(json.dumps({"runs": overall, "steps": steps}, indent=2, default=str))
                return 0
            if not overall["runs"]:
                print("no runs recorded")
                return 0
            print(f"last {overall['runs']} runs: {overall['success_rate_pct']}% succeeded, "
                  f"median {_fmt_s(overall['median_s'])}, p95 {_fmt_s(overall['p95_s'])}, "
                  f"max {_fmt_s(overall['max_s'])}")
            print(f"{'step':<34}{'runs':>5}{'ok %':>7}{'median':>9}{'p95':>9}{'max':>9}"
                  f"{'last':>9}")
            for st in steps:
                flag = "  SLOW" if st["slow"] else ""
                print(f"{st['step']:<34}{st['runs']:>5}{st['success_rate_pct']:>7}"
                      f"{_fmt_s(st['median_s']):>9}{_fmt_s(st['p95_s']):>9}"
                      f"{_fmt_s(st['max_s']):>9}{_fmt_s(st['last_duration_s']):>9}{flag}")
            return 0
        rows = run_history(con, args.limit, pipeline=args.pipeline,
                           status="failed" if args.failed else None)
    finally:
        store.close()
    if args.json:
        print(json.dumps(rows, indent=2, default=str))
        return 0
    if not rows:
        print("no runs recorded")
    for r in rows:
        started = r["started_at"].strftime("%Y-%m-%d %H:%M:%S") if r["started_at"] else "-"
        problems = [f"{r[k]} {k.replace('_', ' ')}" for k in
                    ("failed", "upstream_failed", "not_run") if r[k]]
        detail = f" ({', '.join(problems)})" if problems else ""
        print(f"{started}  {r['run_id']:<34} {r['status']:<8} {_fmt_s(r['duration_s']):>9}  "
              f"{r['succeeded']}/{r['steps']} steps ok  {r['trigger'] or '-'}{detail}")
    return 0


def _backfill(args: argparse.Namespace, sources) -> int:
    import json

    from lakehouse.orchestration.backfill import (
        BackfillError,
        BackfillOptions,
        backfill_history,
        plan_backfill,
        run_backfill,
    )

    names = args.sources or list(sources)
    unknown = [n for n in names if n not in sources]
    if unknown:
        log.error("Unknown source(s) %s. Try: %s", unknown, ", ".join(sources))
        return 1
    if args.history:
        store = BronzeStore(args.db)
        try:
            rows = [r for r in backfill_history(store) if r["source"] in names]
        finally:
            store.close()
        if args.json:
            print(json.dumps(rows, indent=2, default=str))
            return 0
        if not rows:
            print("no backfills logged")
        for r in rows:
            note = " (truncated)" if r["truncated"] else ""
            err = f" {r['error']}" if r["error"] else ""
            print(f"{r['backfill_id']} {r['source']} {r['column_name']} "
                  f"{r['window_start']}..{r['window_end']} [{r['status']}] "
                  f"{r['records']} records{note}{err}")
        return 0
    if not (args.start and args.end):
        log.error("--start and --end are required (or use --history)")
        return 1
    fixtures_dir = None
    if args.fixtures:
        from lakehouse.fixtures import DEFAULT_FIXTURES

        fixtures_dir = args.fixtures_dir or DEFAULT_FIXTURES
    try:
        opts = BackfillOptions(
            sources={n: sources[n] for n in names}, start=args.start, end=args.end,
            chunk=args.chunk, by=args.by, max_records=args.max_records,
            fixtures_dir=fixtures_dir, force=args.force, fail_fast=args.fail_fast,
            client_factory=lambda: SocrataClient(app_token=os.getenv("SOCRATA_APP_TOKEN")),
        )
        plan = plan_backfill(opts)
    except BackfillError as exc:
        log.error("%s", exc)
        return 1
    if args.plan:
        for item in plan:
            print(f"{item.source} {item.window}: {item.where}")
        print(f"{len(plan)} windows")
        return 0
    store = BronzeStore(args.db)
    try:
        result = run_backfill(store, opts, backfill_id=args.backfill_id)
    finally:
        store.close()
    build = None
    if args.build and result.ok:
        from lakehouse.orchestration.pipeline import PipelineOptions, run_pipeline

        build = run_pipeline(
            args.db,
            PipelineOptions(sources=opts.sources, dq_gate=args.dq_gate),
            select=["silver", "gold", "gold_checks"], trigger="backfill")
    if args.json:
        payload = result.to_dict()
        if build is not None:
            payload["build"] = {"run_id": build.run_id, "ok": build.ok,
                                "steps": [s.to_dict() for s in build.steps]}
        print(json.dumps(payload, indent=2, default=str))
    else:
        print(f"backfill {result.backfill_id}")
        for w in result.windows:
            note = " (truncated)" if w.truncated else ""
            detail = f"{w.records} records{note}" if w.status == "success" else w.error
            print(f"  [{w.status}] {w.source} {w.window}: {detail}")
        print(result.summary() + ("" if result.ok else " (FAILED)"))
        if args.build and not result.ok:
            print("build skipped: the backfill had failed windows")
        if build is not None:
            print(f"build {build.run_id}: {build.summary()}"
                  + ("" if build.ok else " (FAILED)"))
            for s in build.steps:
                if s.status != "success":
                    print(f"  [{s.status}] {s.name} {s.error or ''}".rstrip())
    return 0 if result.ok and (build is None or build.ok) else 1


def _silver(args: argparse.Namespace) -> int:
    select = args.names or None
    try:
        order = REGISTRY.plan(select, not args.no_downstream, args.upstream)
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    if args.list:
        for i, name in enumerate(order, 1):
            t = REGISTRY.transforms[name]
            deps = f"  (after {', '.join(t.depends_on)})" if t.depends_on else ""
            print(f"{i:>2}. {name}{deps}")
        return 0
    ctx = Context(args.areas, args.area_property, full_refresh=args.full_refresh,
                  dq_gate=args.dq_gate)
    if args.areas:
        try:
            ctx.areas()
        except (OSError, ValueError) as exc:
            log.error("Cannot load community areas: %s", exc)
            return 1
    store = BronzeStore(args.db)
    try:
        steps = REGISTRY.run(store, select, ctx, not args.no_downstream, args.upstream)
    finally:
        store.close()
    for step in steps:
        if step.status != "ok":
            print(f"[{step.status}] {step.name}: {step.reason}")
        elif isinstance(step.result, BuildResult):
            _print_build(step.result)
        elif isinstance(step.result, silver_geo.GeoResult):
            _print_geo(step.result, args.areas is not None)
        else:
            print(f"[ok] {step.name}")
    failed = [s.name for s in steps if s.status == "failed"]
    requested = set(select or [])
    requested_skipped = [s.name for s in steps if s.status == "skipped" and s.name in requested]
    counts = {k: sum(s.status == k for s in steps) for k in ("ok", "skipped", "failed")}
    print(f"{counts['ok']} ok, {counts['skipped']} skipped, {counts['failed']} failed")
    return 1 if failed or requested_skipped else 0


def _checks(args: argparse.Namespace, sources) -> int:
    import json

    from lakehouse.quality import results as qr

    store = BronzeStore(args.db)
    try:
        if args.action == "report":
            from lakehouse.quality import report

            path = report.write(store.con, args.out or report.DEFAULT_REPORT)
            print(f"wrote {path}")
            return 0
        if args.action == "run":
            from lakehouse.quality.gate import run_gated

            gated = run_gated(store, sources, args.fail_fast, args.anomaly_severity)
            run = qr.record(store.con, gated.rows)
            c = run.counts
            print(f"check run {run.check_run_id}: {c['pass']} pass, {c['warn']} warn, "
                  f"{c['fail']} fail, {c['skipped']} skipped")
            for r in gated.rows:
                if r.status in ("fail", "warn"):
                    print(f"  {r.status.upper():<4} {r.check_type:<11} {r.target}: {r.check_name}")
            if gated.stopped_at is not None:
                s = gated.stopped_at
                print(f"stopped early (fail-fast) at {s.check_type} {s.target}: {s.check_name}")
            bad = gated.errors or (args.fail_on == "warn" and gated.warnings)
            return 1 if bad else 0
        if args.action == "latest":
            data = qr.latest(store.con)
        elif args.action == "history":
            data = qr.history(store.con, args.target, args.check, status=args.status,
                              limit=args.limit)
        elif args.action == "runs":
            data = qr.runs(store.con, args.limit)
        else:
            data = qr.pass_rate_by_day(store.con, args.days)
    finally:
        store.close()
    if args.json:
        print(json.dumps(data, indent=2, default=str))
        return 0
    if not data:
        print("no stored results")
    for row in data:
        if args.action == "latest":
            since = f", last pass {row['last_pass_at']:%Y-%m-%d %H:%M}" if row["last_pass_at"] \
                else ", never passed"
            streak = f"{row['streak']}x" if row["status"] != "pass" else ""
            print(f"{row['status'].upper():<7} {streak:>4} {row['check_type']:<11} "
                  f"{row['target']}: {row['check_name']}"
                  f"{since if row['status'] != 'pass' else ''}")
        elif args.action == "history":
            print(f"{row['checked_at']:%Y-%m-%d %H:%M}  {row['status']:<7} "
                  f"{row['check_type']:<11} {row['target']}: {row['check_name']}")
        elif args.action == "runs":
            print(f"{row['started_at']:%Y-%m-%d %H:%M}  {row['check_run_id']}  "
                  f"pass={row['passed']} warn={row['warned']} fail={row['failed']} "
                  f"skipped={row['skipped']}")
        else:
            rate = "n/a" if row["pass_rate"] is None else f"{row['pass_rate']:.1%}"
            print(f"{row['day']}  {row['check_type']:<11} {row['checks']:>5} checks  {rate}")
    return 0


def _anomalies(args: argparse.Namespace) -> int:
    import json

    from lakehouse.quality.anomalies import run_checks

    store = BronzeStore(args.db)
    try:
        results = run_checks(
            store.con, args.series or None, args.days, window=args.window,
            threshold=args.threshold, min_history=args.min_history, seasonal=args.seasonal,
        )
        if args.record:
            from lakehouse.quality.results import from_anomalies, record

            record(store.con, from_anomalies(results, severity=args.severity))
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    finally:
        store.close()
    if args.json:
        print(json.dumps([r.to_dict() for r in results], indent=2))
    else:
        if not results:
            print("no series with data")
        for r in results:
            if r.status == "insufficient_history":
                detail = f"only {r.history_points} baseline days"
            else:
                detail = f"z={r.z:+.2f} vs mean {r.mean:g} (std {r.std:g}, n={r.history_points})"
            label = "ANOMALY" if args.severity == "error" else "WARN"
            flag = f"{label} ({r.direction})" if r.status == "anomaly" else r.status
            print(f"{r.day}  {r.series:<34} {r.value:>8}  {flag}: {detail}")
    anomalous = any(r.status == "anomaly" for r in results)
    return 1 if anomalous and args.severity == "error" else 0


def _freshness(args: argparse.Namespace, sources) -> int:
    import json

    from lakehouse.quality.freshness import STATUSES, check_all, worst

    unknown = [s for s in args.sources if s not in sources]
    if unknown:
        log.error("Unknown source(s): %s", ", ".join(unknown))
        return 1
    selected = {k: v for k, v in sources.items() if not args.sources or k in args.sources}
    store = BronzeStore(args.db)
    try:
        results = check_all(store, selected)
        if args.record:
            from lakehouse.quality.results import from_freshness, record

            record(store.con, from_freshness(results))
    finally:
        store.close()
    if args.json:
        print(json.dumps([r.to_dict() for r in results], indent=2))
    else:
        for r in results:
            limits = f"warn > {r.warn_after_hours:g} h, error > {r.error_after_hours:g} h"
            print(f"{r.status.upper():<5} {r.source:<26} {r.check:<9} {r.reason} ({limits})")
    level = worst(results)
    return 1 if STATUSES.index(level) >= STATUSES.index(args.fail_on) else 0


def _dq(args: argparse.Namespace) -> int:
    import json

    from lakehouse.alerts import from_suites as dq_alerts
    from lakehouse.quality.suites import run_all

    sinks = _alert_sinks(args)
    if sinks is None:
        return 1
    store = BronzeStore(args.db)
    try:
        tables = args.tables or None
        if args.gold:
            from lakehouse.quality.gold_suites import GOLD_SUITES

            tables = list(GOLD_SUITES) + list(args.tables)
        suites = run_all(store.con, tables)
        if args.record:
            from lakehouse.quality.results import from_suites, record

            record(store.con, from_suites(suites))
    except ValueError as exc:
        log.error("%s", exc)
        return 1
    finally:
        store.close()
    if not (args.write_baseline or args.baseline):
        _send_alerts(args.db, dq_alerts(suites, warnings=args.alert_warnings), sinks)
    if args.json:
        print(json.dumps([
            {"table": s.table, "skipped": s.skipped, "passed": s.passed,
             "results": [r.to_dict() for r in s.results]}
            for s in suites
        ], indent=2, default=str))
    else:
        for s in suites:
            if s.skipped:
                print(f"{s.table}: skipped (table does not exist)")
                continue
            ran = [r for r in s.results if not r.skipped]
            ok = sum(r.passed for r in ran)
            extra = f" ({len(s.warnings)} warning(s))" if s.warnings else ""
            if s.skipped_checks:
                extra += f" ({len(s.skipped_checks)} skipped)"
            print(f"{s.table}: {ok}/{len(ran)} expectations passed{extra}")
            for r in s.failed:
                detail = r.error or (
                    f"{r.failing_rows}/{r.total_rows} rows ({r.failing_share:.2%}), "
                    f"allowed {1 - r.mostly:.2%}"
                )
                sample = f" e.g. {', '.join(map(str, r.sample))}" if r.sample else ""
                print(f"  {r.status.upper()} {r.name}: {detail}{sample}")
    if args.write_baseline:
        from lakehouse.quality import baseline

        snap = baseline.save(args.write_baseline, suites)
        n = sum(len(c) for c in snap.values())
        print(f"wrote baseline with {n} expected finding(s) to {args.write_baseline}")
        return 0
    if args.baseline:
        from lakehouse.quality import baseline

        diff = baseline.compare(suites, baseline.load(args.baseline))
        for table, check, was, now in diff.new:
            print(f"NEW      {table}: {check} ({was} -> {now})")
        for table, check, was, now in diff.resolved:
            print(f"RESOLVED {table}: {check} ({was} -> {now}); update the baseline")
        print("baseline: matches" if diff.clean else
              f"baseline: {len(diff.new)} new, {len(diff.resolved)} resolved")
        if diff.new:
            from lakehouse.alerts import Alert

            lines = [f"{t}: {c} ({was} -> {now})" for t, c, was, now in diff.new]
            _send_alerts(args.db, [Alert(
                "dq_failure", "error",
                f"{len(diff.new)} new data-quality finding(s) vs the baseline",
                "\n".join(f"- {line}" for line in lines), source="dq",
                details={"baseline": args.baseline, "new": lines})], sinks)
        return 0 if diff.clean else 1
    errors = any(s.errors for s in suites)
    warnings = any(s.warnings for s in suites)
    return 1 if errors or (args.fail_on == "warn" and warnings) else 0


if __name__ == "__main__":
    raise SystemExit(main())
