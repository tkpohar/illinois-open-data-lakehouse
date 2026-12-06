import json
from pathlib import Path

import duckdb
import pytest

from lakehouse import cli
from lakehouse.gold.crime_types import (
    FBI_CODES,
    PRIMARY_TYPE_CATEGORY,
    UNKNOWN_KEY,
    build_crime_types,
    crime_type_key_sql,
)
from lakehouse.silver import crimes
from lakehouse.silver.typing import MissingInputError
from lakehouse.storage.bronze import BronzeStore

CRIMES = json.loads((Path(__file__).parent / "fixtures" / "chicago_crimes_sample.json"
                     ).read_text())
BASE = CRIMES[0]


def crime(i, iucr, ptype, desc, fbi):
    return {**BASE, "id": str(i), "iucr": iucr, "primary_type": ptype, "description": desc,
            "fbi_code": fbi}


@pytest.fixture
def store():
    s = BronzeStore(":memory:")
    yield s
    s.close()


def build(store, recs):
    store.write("chicago_crimes", recs, primary_key="id")
    crimes.build(store)
    return build_crime_types(store.con)


def dim(store):
    cur = store.con.execute("SELECT * FROM gold.dim_crime_type")
    cols = [d[0] for d in cur.description]
    return {(r["primary_type"], r["description"]): r
            for r in (dict(zip(cols, x, strict=True)) for x in cur.fetchall())}


def test_fbi_code_mapping_is_consistent():
    assert len(FBI_CODES) == 26
    index = {k for k, (_, part, _) in FBI_CODES.items() if part == "I"}
    assert index == {"01A", "01B", "02", "03", "04A", "04B", "05", "06", "07", "09"}
    violent = {k for k, (_, _, c) in FBI_CODES.items() if c == "violent"}
    assert violent == {"01A", "02", "03", "04A", "04B"}
    assert all(c in ("violent", "property", "other") for _, _, c in FBI_CODES.values())
    assert set(PRIMARY_TYPE_CATEGORY.values()) <= {"violent", "property"}
    assert "ASSAULT" not in PRIMARY_TYPE_CATEGORY and "BATTERY" not in PRIMARY_TYPE_CATEGORY


def test_classification(store):
    res = build(store, [
        crime(1, "0486", "BATTERY", "DOMESTIC BATTERY SIMPLE", "08B"),
        crime(2, "041A", "BATTERY", "AGGRAVATED: HANDGUN", "04B"),
        crime(3, "0820", "THEFT", "$500 AND UNDER", "6"),      # unpadded FBI code
        crime(4, "0110", "HOMICIDE", "FIRST DEGREE MURDER", None),
        crime(5, "0460", "BATTERY", "SIMPLE", None),
        crime(6, "9999", "WEIRD", "THING", "99"),
    ])
    d = dim(store)
    assert {k: (v["fbi_code"], v["category"], v["category_source"], v["is_index_crime"])
            for k, v in d.items() if k != ("UNKNOWN", "UNKNOWN")} == {
        ("BATTERY", "DOMESTIC BATTERY SIMPLE"): ("08B", "other", "fbi_code", False),
        ("BATTERY", "AGGRAVATED: HANDGUN"): ("04B", "violent", "fbi_code", True),
        ("THEFT", "$500 AND UNDER"): ("06", "property", "fbi_code", True),
        ("HOMICIDE", "FIRST DEGREE MURDER"): (None, "violent", "primary_type", None),
        ("BATTERY", "SIMPLE"): (None, "unclassified", "none", None),
        ("WEIRD", "THING"): ("99", "unclassified", "none", None),
    }
    assert d[("THEFT", "$500 AND UNDER")]["fbi_description"] == "Larceny"
    assert res.unknown_fbi_codes == ["99"] and res.missing_fbi_code == 2
    assert res.categories == {"other": 1, "property": 1, "unclassified": 2, "violent": 2}


def test_grain_is_combination_and_fbi_code_is_the_mode(store):
    build(store, [
        crime(1, "0486", "BATTERY", "DOMESTIC BATTERY SIMPLE", "08B"),
        crime(2, "0486", "BATTERY", "DOMESTIC BATTERY SIMPLE", "08B"),
        crime(3, "0486", "BATTERY", "DOMESTIC BATTERY SIMPLE", "04B"),
        crime(4, "0486", "BATTERY", "SOMETHING ELSE", "08B"),  # same IUCR, other description
    ])
    d = dim(store)
    row = d[("BATTERY", "DOMESTIC BATTERY SIMPLE")]
    assert (row["occurrences"], row["fbi_code"], row["fbi_code_variants"]) == (3, "08B", 2)
    assert ("BATTERY", "SOMETHING ELSE") in d and len(d) == 3


def test_fixture_crimes(store):
    res = build(store, CRIMES)
    d = dim(store)
    assert d[("THEFT", "RETAIL THEFT")]["category"] == "property"
    assert d[("MOTOR VEHICLE THEFT", "AUTOMOBILE")]["category_source"] == "primary_type"
    assert d[("ASSAULT", "SIMPLE")]["category"] == "unclassified"
    assert res.rows == 6 and res.missing_fbi_code == 5


def test_keys_are_deterministic_and_every_crime_joins(store):
    build(store, CRIMES + [{**BASE, "id": "77", "iucr": None, "primary_type": None,
                            "description": None}])
    first = sorted(store.con.execute("SELECT crime_type_key FROM gold.dim_crime_type").fetchall())
    build_crime_types(store.con)
    assert sorted(store.con.execute("SELECT crime_type_key FROM gold.dim_crime_type"
                                    ).fetchall()) == first
    key = crime_type_key_sql("iucr", "primary_type", "description")
    orphans = store.con.execute(
        f"SELECT count(*) FROM silver.crimes WHERE {key} NOT IN "
        "(SELECT crime_type_key FROM gold.dim_crime_type)").fetchone()[0]
    assert orphans == 0
    unknown = store.con.execute("SELECT occurrences, category FROM gold.dim_crime_type "
                                f"WHERE crime_type_key = {UNKNOWN_KEY}").fetchone()
    assert unknown == (1, "unclassified")
    n, distinct = store.con.execute("SELECT count(*), count(DISTINCT crime_type_key) "
                                    "FROM gold.dim_crime_type").fetchone()
    assert n == distinct


def test_key_function_independent_of_engine_hash():
    import hashlib

    con = duckdb.connect()
    expr = crime_type_key_sql("'0486'", "'BATTERY'", "'X'")
    k = con.execute("SELECT " + expr).fetchone()[0]
    assert k == int(hashlib.md5(b"0486|BATTERY|X").hexdigest()[:15], 16)
    unknown = crime_type_key_sql("NULL", "NULL", "NULL")
    assert con.execute("SELECT " + unknown).fetchone() == (UNKNOWN_KEY,)


def test_requires_silver_crimes(store):
    with pytest.raises(MissingInputError, match="silver.crimes"):
        build_crime_types(store.con)


def test_cli_gold_crime_types(tmp_path, capsys):
    db = str(tmp_path / "lh.duckdb")
    assert cli.main(["gold", "crime-types", "--db", db]) == 1
    s = BronzeStore(db)
    s.write("chicago_crimes", CRIMES, primary_key="id")
    crimes.build(s)
    s.close()
    capsys.readouterr()
    assert cli.main(["gold", "crime-types", "--db", db]) == 0
    out = capsys.readouterr().out
    assert "gold.dim_crime_type: 6 rows (property=2, unclassified=3)" in out
    assert "5 crime type(s) without an FBI code" in out
