"""Data governance (Milestone 59): classification, minimisation at ingestion, the
content scan, retention, takedowns and the generated policy tables."""

import json
import re
import shutil
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pytest
import yaml

from lakehouse import catalog, cli, governance
from lakehouse.config import load_sources
from lakehouse.storage.bronze import BronzeStore

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
DOC = (ROOT / "docs" / "governance.md").read_text()
NOW = datetime(2027, 1, 1, 12, 0)

URBANA = {":id": "row-1", ":updated_at": "2025-10-10T14:02:11.000Z",
          "incident_number": "U23-1", "date_of_arrest": "2023-01-04T09:30:00.000",
          "arrest_type_description": "CUSTODIAL ARREST", "age_at_arrest": "34",
          "arrestee_sex": "F", "arrestee_race": "WHITE", "arrestee_home_zip": "61801",
          "arrestee_home_city": "URBANA", "mapped_address": "100 MAIN ST"}


@pytest.fixture(scope="module")
def entries():
    return catalog.collect()


@pytest.fixture(scope="module")
def pipeline_db(tmp_path_factory):
    db = tmp_path_factory.mktemp("gov") / "lakehouse.duckdb"
    assert cli.main(["run", "--fixtures", "--db", str(db), "--no-alerts"]) == 0
    assert cli.main(["dq", "--gold", "--db", str(db), "--record"]) == 0
    return db


@pytest.fixture
def db(pipeline_db, tmp_path):
    copy = tmp_path / "copy.duckdb"
    shutil.copy(pipeline_db, copy)
    return copy


@pytest.fixture
def store():
    s = BronzeStore(":memory:")
    yield s
    s.close()


# --- classification ---------------------------------------------------------------------


def test_every_column_has_a_class_and_none_is_personal(entries):
    for e in entries:
        for c in e.columns:
            cls = governance.classify(e.name, c.name)
            assert cls in governance.CLASSES, f"{e.name}.{c.name}"
            assert cls != "personal", f"{e.name}.{c.name}"
    assert governance.unreviewed_columns(entries) == []
    assert governance.stale_names(entries) == []


def test_known_sensitive_columns(entries):
    assert governance.classify("silver.service_requests", "street_address") == "location"
    assert governance.classify("gold.fact_taxi_trips", "taxi_id") == "identifier"
    assert governance.classify("gold.fact_crime_incidents", "block") == "location"
    assert governance.classify("gold.dim_date", "date") == "public"
    assert governance.classify("ops.pipeline_runs", "run_id") == "operational"
    assert governance.classify("silver.crimes", "ingested_at") == "operational"
    assert governance.classify("bronze.chicago_311_requests", "payload") == "location"
    # personal and excluded fields are not stored, so what is left is an identifier
    assert governance.classify("bronze.illinois_urbana_arrests", "payload") == "identifier"


def test_a_new_risky_column_must_be_classified(entries):
    fake = catalog.TableEntry("gold.fact_x", "table", "x", [
        catalog.ColumnEntry("home_address", "VARCHAR", "x"),
        catalog.ColumnEntry("driver_name", "VARCHAR", "x"),
        catalog.ColumnEntry("fare", "DOUBLE", "x")])
    assert governance.unreviewed_columns([*entries, fake]) == [
        "gold.fact_x.driver_name", "gold.fact_x.home_address"]


def test_every_source_field_is_reviewed():
    assert set(governance.SOURCE_FIELDS) == set(load_sources())
    for source, fields in governance.SOURCE_FIELDS.items():
        assert set(fields.values()) <= set(governance.CLASSES), source
        assert set(governance.EXCLUDED_FIELDS.get(source, {})) <= set(fields), source
    names = {"chicago_crimes": "chicago_crimes_sample", "chicago_311_requests":
             "chicago_311_sample", "chicago_taxi_trips": "chicago_taxi_sample",
             "illinois_urbana_arrests": "illinois_urbana_arrests_sample"}
    for source, fixture in names.items():
        for record in json.loads((FIXTURES / f"{fixture}.json").read_text()):
            for key in record:
                assert governance.field_class(source, key), (source, key)
    assert governance.field_class("chicago_crimes", ":@computed_region_abcd") == "location"
    assert governance.field_class("chicago_crimes", "victim_name") is None


def test_excluded_fields_are_the_personal_ones_plus_the_listed_ones():
    drop = governance.excluded_fields("illinois_urbana_arrests")
    assert {"age_at_arrest", "arrestee_race", "arrestee_home_zip", "mapped_address"} <= drop
    assert "incident_number" not in drop
    assert governance.excluded_fields("chicago_crimes") == frozenset()


# --- minimisation -----------------------------------------------------------------------


def test_personal_fields_are_never_stored(store):
    store.write("illinois_urbana_arrests", [URBANA], ":id", ":updated_at", run_id="r1")
    (payload,) = store.con.execute(
        "SELECT payload FROM bronze.illinois_urbana_arrests").fetchone()
    stored = json.loads(payload)
    assert stored == {k: v for k, v in URBANA.items()
                      if k not in governance.excluded_fields("illinois_urbana_arrests")}
    snapshot = store.schema_snapshot("illinois_urbana_arrests")
    assert "arrestee_race" not in snapshot.fields and "incident_number" in snapshot.fields
    assert URBANA["arrestee_race"] == "WHITE"  # the caller's record is not modified


def test_other_sources_are_stored_unchanged(store):
    record = json.loads((FIXTURES / "chicago_crimes_sample.json").read_text())[0]
    store.write("chicago_crimes", [record], "id", "updated_on", run_id="r1")
    (payload,) = store.con.execute("SELECT payload FROM bronze.chicago_crimes").fetchone()
    assert json.loads(payload) == record


def test_minimise_cleans_rows_stored_before_the_policy(store):
    store.write("illinois_urbana_arrests", [URBANA], ":id", ":updated_at", run_id="r1")
    store.con.execute("INSERT INTO bronze.illinois_urbana_arrests VALUES "
                      "('row-2', ?, TIMESTAMP '2024-01-01', 'old', 0)",
                      [json.dumps({**URBANA, ":id": "row-2"})])
    assert governance.minimise(store.con) == {"illinois_urbana_arrests": 1}
    assert governance.minimise(store.con, apply=True) == {"illinois_urbana_arrests": 1}
    assert governance.minimise(store.con) == {"illinois_urbana_arrests": 0}
    payloads = [json.loads(p) for (p,) in store.con.execute(
        "SELECT payload FROM bronze.illinois_urbana_arrests ORDER BY record_key").fetchall()]
    assert payloads[0] == payloads[1] | {":id": "row-1"}
    assert payloads[1]["incident_number"] == "U23-1" and "age_at_arrest" not in payloads[1]


# --- retention --------------------------------------------------------------------------


def test_every_table_has_a_retention_rule(entries):
    rules = governance.retention_rules(entries)
    assert set(rules) == {e.name for e in entries}
    assert rules["bronze.chicago_crimes"].kind == "superseded"
    assert rules["bronze.chicago_crimes__latest"].kind == "view"
    assert rules["gold.fact_taxi_trips"].kind == "rebuilt"
    assert rules["bronze._ingestion_log"].kind == "forever"  # holds the watermark
    assert rules["quality.results"].parent == "quality.check_runs"
    fake = catalog.TableEntry("ops.new_log", "table", "x", [])
    with pytest.raises(ValueError, match="no retention rule for ops.new_log"):
        governance.retention_rules([*entries, fake])


def _versions(store, rows):
    """Write versions of crime records and backdate them: (key, updated_on, days_ago)."""
    for i, (key, updated, _) in enumerate(rows):
        store.write("chicago_crimes", [{"id": key, "updated_on": updated}], "id",
                    "updated_on", run_id=f"r{i}")
    for i, (_, _, days) in enumerate(rows):
        store.con.execute("UPDATE bronze.chicago_crimes SET ingested_at = ? WHERE run_id = ?",
                          [NOW - timedelta(days=days), f"r{i}"])


def test_superseded_versions_expire_and_the_latest_is_kept(store, entries):
    _versions(store, [("A", "2024-01-01", 800), ("A", "2025-01-01", 500),
                      ("A", "2026-06-01", 100), ("B", "2024-01-01", 900),
                      ("C", "2026-01-01", 300), ("C", "2026-02-01", 200)])
    latest = store.latest("chicago_crimes")
    rules = {t: r for t, r in governance.retention_rules(entries).items()
             if t == "bronze.chicago_crimes"}
    (action,) = governance.plan(store.con, NOW, rules)
    assert (action.table, action.rows) == ("bronze.chicago_crimes", 2)  # A's first two
    governance.apply(store.con, NOW, rules)
    assert store.latest("chicago_crimes") == latest  # B is old but the latest version
    left = store.con.execute("SELECT record_key, payload->>'updated_on' FROM "
                             "bronze.chicago_crimes ORDER BY 1, 2").fetchall()
    assert left == [("A", "2026-06-01"), ("B", "2024-01-01"), ("C", "2026-01-01"),
                    ("C", "2026-02-01")]  # C's superseded version is not a year old


def test_run_and_check_history_expire_with_their_children(db, entries):
    con = duckdb.connect(str(db))
    try:
        runs, steps, checks, results = (con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                                        for t in ("ops.pipeline_runs",
                                                  "ops.pipeline_step_runs",
                                                  "quality.check_runs", "quality.results"))
        assert min(runs, steps, checks, results) > 0
        assert all(a.rows == 0 for a in governance.plan(con, NOW))  # nothing is a year old
        later = datetime.now() + timedelta(days=governance.LOG_DAYS + 1)
        planned = {a.table: a.rows for a in governance.plan(con, later)}
        assert planned["ops.pipeline_runs"] == runs
        assert planned["ops.pipeline_step_runs"] == steps
        assert planned["quality.check_runs"] == checks
        assert planned["quality.results"] == results
        governance.apply(con, later)
        for table in ("ops.pipeline_runs", "ops.pipeline_step_runs", "quality.check_runs",
                      "quality.results", "silver._build_log"):
            assert con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0, table
        assert con.execute("SELECT count(*) FROM bronze._ingestion_log").fetchone()[0] > 0
        assert con.execute("SELECT count(*) FROM gold.fact_crime_incidents").fetchone()[0] == 5
    finally:
        con.close()


def test_apply_rolls_back_on_error(store, entries, monkeypatch):
    _versions(store, [("A", "2024-01-01", 800), ("A", "2025-01-01", 10)])
    rules = {"bronze.chicago_crimes": governance.retention_rules(entries)[
        "bronze.chicago_crimes"]}

    def boom(con, apply=False):
        raise RuntimeError("disk full")

    monkeypatch.setattr(governance, "minimise", boom)
    with pytest.raises(RuntimeError):
        governance.apply(store.con, NOW, rules)
    assert store.count("chicago_crimes") == 2


# --- takedowns --------------------------------------------------------------------------


def test_forget_then_full_refresh_removes_a_record_everywhere(db):
    con = duckdb.connect(str(db))
    crime_id, key = con.execute(
        "SELECT crime_id, record_key FROM silver.crimes ORDER BY crime_id LIMIT 1").fetchone()
    con.close()
    assert cli.main(["governance", "forget", "chicago_crimes", key, "--db", str(db)]) == 0
    assert cli.main(["governance", "forget", "chicago_crimes", key, "--db", str(db),
                     "--apply"]) == 0
    assert cli.main(["silver", "--db", str(db), "--full-refresh"]) == 0
    assert cli.main(["gold", "all", "--db", str(db)]) == 0
    con = duckdb.connect(str(db), read_only=True)
    try:
        for table, column, value in (("bronze.chicago_crimes", "record_key", key),
                                     ("silver.crimes", "crime_id", crime_id),
                                     ("gold.fact_crime_incidents", "crime_id", crime_id)):
            assert con.execute(f"SELECT count(*) FROM {table} WHERE {column} = ?",
                               [value]).fetchone()[0] == 0, table
        assert con.execute("SELECT count(*) FROM silver.crimes").fetchone()[0] == 4
        assert con.execute("SELECT count(*) FROM gold.fact_crime_incidents").fetchone()[0] == 4
    finally:
        con.close()


def test_forget_counts_versions(store):
    _versions(store, [("A", "2024-01-01", 800), ("A", "2025-01-01", 10),
                      ("B", "2024-01-01", 5)])
    assert governance.forget(store.con, "chicago_crimes", ["A", "Z"]) == 2
    assert governance.forget(store.con, "chicago_crimes", ["A"], apply=True) == 2
    assert [r["id"] for r in store.latest("chicago_crimes")] == ["B"]
    assert governance.forget(store.con, "chicago_taxi_trips", ["A"]) == 0  # no table


# --- review and scan of a database ------------------------------------------------------


def test_review_passes_on_the_pipeline_database(pipeline_db, capsys):
    assert cli.main(["governance", "review", "--db", str(pipeline_db)]) == 0
    assert "every source field and column is classified" in capsys.readouterr().out


def test_review_fails_on_a_new_source_field(db, capsys):
    store = BronzeStore(str(db))
    try:
        store.write("chicago_crimes", [{"id": "X1", "updated_on": "2027-01-01",
                                        "victim_age": "40"}], "id", "updated_on",
                    run_id="new-field")
    finally:
        store.close()
    assert cli.main(["governance", "review", "--db", str(db), "--json"]) == 1
    assert json.loads(capsys.readouterr().out)["unreviewed_fields"] == {
        "chicago_crimes": ["victim_age"]}


@pytest.mark.parametrize("text, pattern", [
    ("call me at (312) 555-0199 please", "phone"),
    ("312.555.0199", "phone"),
    ("jane.doe@example.com", "email"),
    ("ssn 123-45-6789", "ssn"),
])
def test_patterns_find_personal_data(text, pattern):
    con = duckdb.connect()
    try:
        assert con.execute("SELECT regexp_matches(?, ?)",
                           [text, governance.PATTERNS[pattern]]).fetchone()[0]
    finally:
        con.close()


@pytest.mark.parametrize("text", [
    "2026-01-02T08:15:00.000", "SR26-00000001", "41.8818", "-87.6575", "17031081500",
    "1200 W Madison St", "JH100001", "CDOT - Department of Transportation", "0820",
    "2023-06-01 08:00:00", "U23-000101"])
def test_patterns_ignore_ordinary_values(text):
    con = duckdb.connect()
    try:
        for regex in governance.PATTERNS.values():
            assert not con.execute("SELECT regexp_matches(?, ?)", [text, regex]).fetchone()[0]
    finally:
        con.close()


def test_scan_reports_where_never_what(db, capsys):
    assert cli.main(["governance", "scan", "--db", str(db)]) == 0
    con = duckdb.connect(str(db))
    key = con.execute("SELECT min(sr_number) FROM silver.service_requests").fetchone()[0]
    con.execute("UPDATE silver.service_requests SET street_address = "
                "'contact jane.doe@example.com' WHERE sr_number = ?", [key])
    con.close()
    capsys.readouterr()
    assert cli.main(["governance", "scan", "--db", str(db)]) == 1
    out = capsys.readouterr().out
    assert f"silver.service_requests.street_address: 1 rows look like email (e.g. {key})" \
        in out
    assert "jane.doe" not in out
    assert cli.main(["governance", "scan", "--db", str(db), "--json"]) == 1
    (finding,) = json.loads(capsys.readouterr().out)
    assert finding == {"table": "silver.service_requests", "column": "street_address",
                       "pattern": "email", "rows": 1, "keys": [key]}


# --- CLI --------------------------------------------------------------------------------


def test_retention_cli(db, capsys):
    assert cli.main(["governance", "retention", "--db", str(db)]) == 0
    out = capsys.readouterr().out
    assert re.search(r"^ops\.pipeline_runs +0 rows to delete \(older than ", out, re.M)
    assert out.rstrip().endswith("dry run; --apply deletes")
    assert cli.main(["governance", "retention", "--db", str(db), "--as-of", "2099-01-01",
                     "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["applied"] is False
    assert {t["table"]: t["rows"] for t in data["tables"]}["ops.pipeline_runs"] == 1
    assert cli.main(["governance", "retention", "--db", str(db), "--as-of", "2099-01-01",
                     "--apply"]) == 0
    assert re.search(r"^ops\.pipeline_runs +1 row deleted", capsys.readouterr().out, re.M)
    con = duckdb.connect(str(db), read_only=True)
    assert con.execute("SELECT count(*) FROM ops.pipeline_runs").fetchone()[0] == 0
    con.close()


def test_cli_errors(db, tmp_path):
    missing = str(tmp_path / "none.duckdb")
    assert cli.main(["governance", "review", "--db", missing]) == 1
    assert cli.main(["governance", "forget", "nope", "K", "--db", str(db)]) == 2
    with pytest.raises(SystemExit):
        cli.main(["governance", "retention", "--db", str(db), "--as-of", "yesterday"])


# --- docs -------------------------------------------------------------------------------


def test_policy_tables_are_up_to_date():
    assert governance.check(), "docs/governance.md is stale: run `lakehouse docs governance`"


def test_docs_command(tmp_path):
    out = tmp_path / "governance.md"
    out.write_text(re.sub(r"(<!-- generated:classes -->\n).*?(<!-- /generated -->)",
                          r"\1\2", DOC, flags=re.S))
    assert cli.main(["docs", "governance", "--out", str(out), "--check"]) == 1
    assert cli.main(["docs", "governance", "--out", str(out)]) == 0
    assert out.read_text() == DOC


def test_render_requires_every_block():
    with pytest.raises(ValueError, match="no generated block"):
        governance.render("# Governance\n")
    with pytest.raises(ValueError, match="unknown generated block"):
        governance.render(DOC + "\n<!-- generated:nope -->\n<!-- /generated -->\n")


def test_doc_names_every_personal_field_and_retention_period():
    for field, cls in governance.SOURCE_FIELDS["illinois_urbana_arrests"].items():
        if cls == "personal":
            assert f"`{field}`" in DOC
    assert f"{governance.LOG_DAYS} days" in DOC
    assert f"{governance.BRONZE_SUPERSEDED_DAYS} days" in DOC


def test_catalog_shows_each_columns_class(entries):
    page = (ROOT / "docs" / "catalog.md").read_text()
    assert "| `street_address` | VARCHAR | location |" in page
    assert "| `taxi_id` | VARCHAR | identifier |" in page


def test_ci_and_pipeline_run_the_governance_checks():
    ci = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text())
    assert "lakehouse docs governance --check" in [
        s.get("run", "") for s in ci["jobs"]["test"]["steps"]]
    pipeline = (ROOT / ".github" / "workflows" / "pipeline.yml").read_text()
    assert "lakehouse governance review --db pipeline.duckdb" in pipeline
    assert "lakehouse governance scan --db pipeline.duckdb" in pipeline
