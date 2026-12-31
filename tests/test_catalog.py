"""The data catalog (Milestone 58): complete and current metadata, recorded lineage,
grains that hold on real data, the generated page, and the live `lakehouse catalog`."""

import json
import re
import shutil
from pathlib import Path

import duckdb
import pytest
import yaml

from lakehouse import catalog, cli, metrics

ROOT = Path(__file__).resolve().parents[1]
PAGE = (ROOT / "docs" / "catalog.md").read_text()


@pytest.fixture(scope="module")
def entries():
    return catalog.collect()


@pytest.fixture(scope="module")
def by_name(entries):
    return {e.name: e for e in entries}


@pytest.fixture(scope="module")
def fixture_db(tmp_path_factory):
    """A lakehouse built by the pipeline, with its run and check results recorded."""
    db = tmp_path_factory.mktemp("catalog") / "lakehouse.duckdb"
    assert cli.main(["run", "--fixtures", "--db", str(db), "--no-alerts"]) == 0
    assert cli.main(["dq", "--gold", "--db", str(db), "--record"]) == 0
    assert cli.main(["dq", "--gold", "--db", str(db), "--record"]) == 0
    return db


@pytest.fixture
def scratch(fixture_db, tmp_path):
    db = tmp_path / "copy.duckdb"
    shutil.copy(fixture_db, db)
    return db


# --- completeness -----------------------------------------------------------------------


def test_every_table_and_column_is_described(entries):
    assert len(entries) >= 38
    assert {e.layer for e in entries} == set(catalog.LAYERS)
    for e in entries:
        assert e.description.strip() and e.columns, e.name
        for c in e.columns:
            assert c.description.strip() and c.type, f"{e.name}.{c.name}"


def test_the_pipeline_builds_nothing_the_catalog_does_not_know(fixture_db, entries):
    con = duckdb.connect(str(fixture_db), read_only=True)
    try:
        state = catalog.live(con, entries)
    finally:
        con.close()
    assert state.uncatalogued == [] and state.missing == []


def test_a_missing_description_fails(monkeypatch):
    tables = dict(catalog.TABLES)
    del tables["gold.dim_ward"]
    monkeypatch.setattr(catalog, "TABLES", tables)
    with pytest.raises(ValueError, match="no description for table gold.dim_ward"):
        catalog.collect()


def test_a_missing_column_description_fails(monkeypatch):
    columns = dict(catalog.COLUMNS)
    del columns["hour_12"]
    monkeypatch.setattr(catalog, "COLUMNS", columns)
    with pytest.raises(ValueError, match=r"column gold\.dim_time\.hour_12"):
        catalog.collect()


@pytest.mark.parametrize("attr, key, value", [
    ("TABLES", "gold.dim_planet", catalog.TableMeta("Planets.")),
    ("COLUMNS", "planet_key", "Key into planets."),
    ("COLUMN_OVERRIDES", "gold.dim_ward.planet", "A planet."),
])
def test_a_description_of_something_that_does_not_exist_fails(monkeypatch, attr, key, value):
    monkeypatch.setattr(catalog, attr, {**getattr(catalog, attr), key: value})
    with pytest.raises(ValueError, match="descriptions of things that do not exist"):
        catalog.collect()


def test_gold_columns_copied_from_silver_keep_the_silver_description(by_name):
    silver = {c.name: c.description for c in by_name["silver.service_requests"].columns}
    gold = {c.name: c.description for c in by_name["gold.fact_service_requests"].columns}
    for name in ("sr_type", "status", "is_duplicate", "resolution_hours"):
        assert gold[name] == silver[name]
    assert "0 when the location is unknown" in gold["location_key"]


# --- lineage ----------------------------------------------------------------------------


def test_lineage_from_sql():
    statements = [
        "CREATE OR REPLACE TABLE gold.f AS SELECT * FROM silver.a s "
        "JOIN gold.dim_x d ON d.k = s.k",
        "INSERT INTO gold.f SELECT * FROM silver.b",
        "UPDATE gold.f SET k = -1 WHERE k NOT IN (SELECT k FROM gold.dim_y)",
        "SELECT count(*) FROM gold.f",                       # reads only: ignored
        "CREATE TABLE IF NOT EXISTS ops.log (id INTEGER)",   # writes, reads nothing
        "CREATE OR REPLACE VIEW bronze.v AS SELECT * FROM bronze.t",
    ]
    assert catalog.lineage_from_sql(statements) == {
        "gold.f": {"silver.a", "silver.b", "gold.dim_x", "gold.dim_y"},
        "ops.log": set(), "bronze.v": {"bronze.t"}}


def test_recorded_lineage(by_name):
    def up(t):
        return set(by_name[t].upstream)

    assert up("silver.crimes") == {"bronze.chicago_crimes__latest"}
    assert up("bronze.chicago_crimes__latest") == {"bronze.chicago_crimes"}
    assert up("gold.fact_taxi_trips") == {"silver.taxi_trips"}
    assert "gold.fact_crime_incidents" in up("gold.agg_daily_crime_by_community_area")
    assert up("gold.dim_community_area") == {"reference.community_areas"}
    assert up("reference.community_areas_history") == {"reference.community_areas"}
    assert "gold.agg_311_sla_by_department" in by_name["gold.fact_service_requests"].downstream
    assert by_name["bronze.chicago_crimes"].origin.startswith("Socrata dataset `ijzp-q8t2`")
    assert by_name["reference.police_districts"].origin == \
        "seed file `seeds/police_districts.csv`"


def test_data_flows_down_the_layers(entries):
    order = {"bronze": 0, "reference": 0, "silver": 1, "gold": 2}
    for e in entries:
        if e.layer not in order:
            continue
        for parent in e.upstream:
            assert order[parent.split(".")[0]] <= order[e.layer], (parent, e.name)


def test_every_published_table_has_an_origin_or_inputs(entries):
    generated = {"gold.dim_date", "gold.dim_time", "gold.dim_ward"}  # built from code
    for e in entries:
        if e.layer in ("bronze", "reference", "silver", "gold") and not e.internal \
                and e.name not in generated:
            assert e.upstream or e.origin, e.name


# --- grain, checks, keys, KPIs ----------------------------------------------------------


def test_grains_hold_on_the_pipeline_lakehouse(fixture_db, entries):
    con = duckdb.connect(str(fixture_db), read_only=True)
    try:
        for e in entries:
            if not e.grain:
                continue
            cols = ", ".join(e.grain)
            total, distinct = con.execute(
                f"SELECT count(*), count(DISTINCT ({cols})) FROM {e.name}").fetchone()
            assert total == distinct, f"{e.name} is not unique on {cols}"
    finally:
        con.close()
    with_grain = [e for e in entries if e.grain]
    assert len(with_grain) >= len(entries) - 6  # only a few logs have no natural key


def test_checks_keys_and_kpis(by_name):
    from lakehouse.quality.suites import all_suites

    for table, exps in all_suites().items():
        assert by_name[table].checks == len(exps)
    fact = by_name["gold.fact_taxi_trips"]
    assert ("pickup_location_key", "gold.dim_location") in fact.references
    for m in metrics.METRICS.values():
        assert m.id in by_name[m.source].kpis


# --- the page ---------------------------------------------------------------------------


def test_committed_page_is_up_to_date():
    assert catalog.check(), "docs/catalog.md is stale: run `lakehouse docs catalog`"


def test_page_lists_every_table_with_working_anchors(entries):
    headings = {h.replace(".", "").lower() for h in re.findall(r"^### (\S+)$", PAGE, re.M)}
    for e in entries:
        assert f"### {e.name}\n" in PAGE
        for c in e.columns:
            assert f"| `{c.name}` | {c.type} |" in PAGE
    for anchor in re.findall(r"\]\(#([\w-]+)\)", PAGE):
        assert anchor in headings or anchor == "how-this-page-is-built", anchor


def test_lineage_diagram_shows_only_data_tables(entries):
    diagram = PAGE.split("```mermaid", 1)[1].split("```", 1)[0]
    for e in entries:
        node = e.name.replace(".", "_")
        if e.internal or e.layer not in catalog.FLOW_LAYERS:
            assert f"{node}[" not in diagram
        else:
            assert f'{node}["' in diagram
    edges = re.findall(r"^  (\w+) --> (\w+)$", diagram, re.M)
    assert ("silver_crimes", "gold_fact_crime_incidents") in edges


def test_docs_command(tmp_path):
    out = tmp_path / "catalog.md"
    assert cli.main(["docs", "catalog", "--out", str(out), "--check"]) == 1
    assert cli.main(["docs", "catalog", "--out", str(out)]) == 0
    assert out.read_text() == PAGE
    assert cli.main(["docs", "catalog", "--out", str(out), "--check"]) == 0


def test_ci_checks_the_catalog():
    wf = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text())
    runs = [s.get("run", "") for s in wf["jobs"]["test"]["steps"]]
    assert "lakehouse docs catalog --check" in runs


# --- a live database --------------------------------------------------------------------


def test_cli_lists_tables_with_row_counts(fixture_db, capsys):
    assert cli.main(["catalog", "--db", str(fixture_db), "--layer", "gold"]) == 0
    out = capsys.readouterr().out
    con = duckdb.connect(str(fixture_db), read_only=True)
    rows = con.execute("SELECT count(*) FROM gold.dim_date").fetchone()[0]
    con.close()
    assert re.search(rf"^gold\.dim_date +{rows:,} +Calendar dimension", out, re.M)
    assert "silver." not in out


def test_cli_table_detail(fixture_db, capsys):
    assert cli.main(["catalog", "gold.fact_service_requests", "--db", str(fixture_db)]) == 0
    out = capsys.readouterr().out
    assert out.startswith("gold.fact_service_requests (table, ")
    assert "Built from:  silver.service_requests" in out
    assert "Keys into:   created_date_key -> gold.dim_date" in out
    assert "KPIs:        service_requests" in out
    assert re.search(r"^  sr_number +VARCHAR +Service request number$", out, re.M)


def test_cli_json(fixture_db, capsys):
    assert cli.main(["catalog", "--db", str(fixture_db), "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    tables = {t["table"]: t for t in payload["tables"]}
    assert payload["missing"] == [] and payload["uncatalogued"] == []
    assert tables["silver.crimes"]["rows"] == 5
    assert tables["silver.crimes"]["grain"] == ["crime_id"]
    assert tables["gold.dim_ward"]["columns"][0]["name"] == "ward_key"


def test_cli_reports_missing_and_uncatalogued_tables(scratch, capsys, caplog):
    con = duckdb.connect(str(scratch))
    con.execute("DROP TABLE gold.agg_311_sla_by_department")
    con.execute("CREATE TABLE gold.scratchpad (x INTEGER)")
    con.close()
    with caplog.at_level("WARNING"):
        assert cli.main(["catalog", "--db", str(scratch)]) == 0
    assert "Not built yet: gold.agg_311_sla_by_department" in capsys.readouterr().out
    assert any("gold.scratchpad is in the database but not in the catalog" in r.message
               for r in caplog.records)
    assert cli.main(["catalog", "gold.agg_311_sla_by_department", "--db", str(scratch)]) == 1


def test_cli_comment_stores_the_descriptions(scratch, by_name, capsys):
    assert cli.main(["catalog", "--db", str(scratch), "--comment", "--layer", "ops"]) == 0
    written = int(re.search(r"wrote (\d+) comments", capsys.readouterr().out).group(1))
    assert written == sum(1 + len(e.columns) for e in by_name.values())
    con = duckdb.connect(str(scratch), read_only=True)
    try:
        table = con.execute("SELECT comment FROM duckdb_tables() WHERE schema_name = 'gold' "
                            "AND table_name = 'fact_service_requests'").fetchone()[0]
        view = con.execute("SELECT comment FROM duckdb_views() WHERE schema_name = 'bronze' "
                           "AND view_name = 'chicago_crimes__latest'").fetchone()[0]
        column = con.execute("SELECT comment FROM duckdb_columns() WHERE schema_name = "
                             "'gold' AND table_name = 'fact_service_requests' "
                             "AND column_name = 'is_open'").fetchone()[0]
    finally:
        con.close()
    assert table == by_name["gold.fact_service_requests"].description
    assert view == by_name["bronze.chicago_crimes__latest"].description
    is_open = next(c for c in by_name["gold.fact_service_requests"].columns
                   if c.name == "is_open")
    assert column == is_open.description and "'" in column  # quotes survive


def test_cli_errors(fixture_db, tmp_path):
    assert cli.main(["catalog", "gold.nope", "--db", str(fixture_db)]) == 2
    assert cli.main(["catalog", "--db", str(tmp_path / "none.duckdb")]) == 1


def test_comments_skip_what_the_database_does_not_have(entries):
    con = duckdb.connect(":memory:")
    try:
        con.execute("CREATE SCHEMA gold")
        con.execute("CREATE TABLE gold.dim_ward (ward_key INTEGER)")  # one of three columns
        assert catalog.apply_comments(con, entries) == 2
    finally:
        con.close()
