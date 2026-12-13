import re
from pathlib import Path

import pytest
import yaml

from lakehouse import cli
from lakehouse.gold import erd
from lakehouse.gold.facts import CRIME_DIMENSIONS, SR_DIMENSIONS, TAXI_DIMENSIONS
from lakehouse.quality.gold_suites import GOLD_SUITES

ROOT = Path(__file__).parents[1]


@pytest.fixture(scope="module")
def schema():
    return erd.build_schema()


def test_committed_erd_is_up_to_date():
    assert erd.check(), "docs/star-schema.md is stale: run `lakehouse docs erd`"


def test_schema_covers_every_gold_table(schema):
    assert set(schema.columns) == set(GOLD_SUITES)
    for table, grain in schema.grain.items():
        cols = {c for c, _ in schema.columns[table]}
        assert set(grain) <= cols, table
    assert set(schema.grain) == set(schema.columns)  # every table declares a grain


def test_relationships_are_real_foreign_keys(schema):
    for r in schema.relationships:
        assert r.column in {c for c, _ in schema.columns[r.child]}, r
        assert r.parent_column in {c for c, _ in schema.columns[r.parent]}, r
        assert schema.kind(r.parent) == "dim", r
        assert schema.grain[r.parent] == (r.parent_column,), r  # joins on the parent's key


def test_every_fact_key_is_drawn(schema):
    drawn = {(r.child, r.column, r.parent) for r in schema.relationships}
    for fact, dims in (("gold.fact_crime_incidents", CRIME_DIMENSIONS),
                       ("gold.fact_service_requests", SR_DIMENSIONS),
                       ("gold.fact_taxi_trips", TAXI_DIMENSIONS)):
        for key, (dim, _, _) in dims.items():
            assert (fact, key, dim) in drawn


def test_role_playing_dimensions_have_one_edge_per_role(schema):
    taxi_dates = [r.column for r in schema.relationships
                  if r.child == "gold.fact_taxi_trips" and r.parent == "gold.dim_date"]
    assert taxi_dates == ["pickup_date_key", "dropoff_date_key"]


@pytest.mark.parametrize("dtype, expected", [
    ("INTEGER", "INTEGER"), ("VARCHAR[]", "VARCHAR_LIST"), ("DECIMAL(9,2)", "DECIMAL"),
    ("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ"), ("timestamp", "TIMESTAMP"),
    ("STRUCT(a INTEGER)", "STRUCT"),
])
def test_mermaid_type(dtype, expected):
    assert erd.mermaid_type(dtype) == expected


ENTITY = re.compile(r"^    [a-z][a-z0-9_]* \{$")
ATTRIBUTE = re.compile(r"^        [A-Z][A-Z0-9_]* [a-z][a-z0-9_]*( PK| FK| PK, FK)?$")
RELATION = re.compile(r'^    [a-z][a-z0-9_]* \|\|--o\{ [a-z][a-z0-9_]* : "[a-z0-9_]+"$')


def test_mermaid_blocks_are_well_formed():
    text = (ROOT / "docs" / "star-schema.md").read_text()
    blocks = re.findall(r"```mermaid\n(.*?)```", text, re.S)
    assert len(blocks) == 7  # overview + one per fact, aggregate and snowflaked dimension
    for block in blocks:
        lines = block.rstrip("\n").split("\n")
        assert lines[0] == "erDiagram"
        entities = set()
        for line in lines[1:]:
            if ENTITY.match(line):
                entities.add(line.split()[0])
            elif not (ATTRIBUTE.match(line) or RELATION.match(line) or line == "    }"):
                pytest.fail(f"unexpected Mermaid line: {line!r}")
        for line in lines:
            if RELATION.match(line):
                parent, _, child = line.split()[:3]
                assert {parent, child} <= entities, line  # edges only between drawn tables


def test_overview_shows_keys_and_detail_shows_all_columns(schema):
    text = erd.render(schema)
    overview = re.findall(r"```mermaid\n(.*?)```", text, re.S)[0]
    assert "INTEGER date_key FK" in overview and "occurred_at" not in overview
    assert "INTEGER date_key PK, FK" in overview  # aggregate grain column is also a key
    fact = text.split("## `gold.fact_crime_incidents`")[1].split("## ")[0]
    assert "TIMESTAMP occurred_at" in fact and "BIGINT crime_id PK" in fact


def test_render_from_a_hand_made_schema():
    s = erd.Schema(
        columns={"gold.dim_x": [("x_key", "INTEGER"), ("label", "VARCHAR")],
                 "gold.fact_y": [("y_id", "BIGINT"), ("x_key", "INTEGER"),
                                 ("tags", "VARCHAR[]")]},
        grain={"gold.dim_x": ("x_key",), "gold.fact_y": ("y_id",)},
        relationships=[erd.Relationship("gold.fact_y", "x_key", "gold.dim_x", "x_key")],
    )
    text = erd.render(s)
    assert 'dim_x ||--o{ fact_y : "x_key"' in text
    assert "VARCHAR_LIST tags" in text and "INTEGER x_key FK" in text
    assert "| `gold.fact_y` | fact | `y_id` | 3 |" in text


def test_cli_docs_erd_write_and_check(tmp_path, capsys):
    out = tmp_path / "erd.md"
    assert cli.main(["docs", "erd", "--out", str(out), "--check"]) == 1
    assert "is stale; run `lakehouse docs erd`" in capsys.readouterr().out
    assert cli.main(["docs", "erd", "--out", str(out)]) == 0
    assert out.read_text() == (ROOT / "docs" / "star-schema.md").read_text()
    assert cli.main(["docs", "erd", "--out", str(out), "--check"]) == 0


def test_ci_checks_the_erd():
    wf = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text())
    runs = [s.get("run", "") for s in wf["jobs"]["test"]["steps"]]
    assert "lakehouse docs erd --check" in runs
