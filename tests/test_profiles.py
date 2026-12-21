"""Config profiles (dev / prod): loading, inheritance, validation, CLI precedence."""

import json
import textwrap
from pathlib import Path

import pytest
import yaml

from lakehouse import cli
from lakehouse.profiles import (
    DEFAULT_PROFILES,
    ProfileError,
    apply,
    command_defaults,
    load_profiles,
    profiles_path,
    resolve,
    selected,
)


def write(tmp_path, text, name="profiles.yaml"):
    path = tmp_path / name
    path.write_text(textwrap.dedent(text))
    return path


@pytest.fixture
def profiles_file(tmp_path, monkeypatch):
    path = write(tmp_path, """
        profiles:
          base:
            description: shared
            log_level: WARNING
            defaults:
              db: base.duckdb
              max_records: 10
            commands:
              run:
                fixtures: true
                retry_delay: 1
          child:
            extends: base
            log_json: true
            defaults:
              db: child.duckdb
            commands:
              run:
                dq_gate: true
                retry_delay: 2
              backfill:
                chunk: week
    """)
    monkeypatch.setenv("LAKEHOUSE_PROFILES", str(path))
    monkeypatch.delenv("LAKEHOUSE_PROFILE", raising=False)
    return path


# --- loading and inheritance ----------------------------------------------------------


def test_resolve_merges_the_extends_chain(profiles_file):
    p = resolve("child")
    assert p.chain == ["child", "base"] and p.path == profiles_file
    assert (p.log_level, p.log_json) == ("WARNING", True)
    assert p.defaults == {"db": "child.duckdb", "max_records": 10}
    assert p.commands == {"run": {"fixtures": True, "retry_delay": 2, "dq_gate": True},
                          "backfill": {"chunk": "week"}}
    assert p.description == ""  # descriptions are not inherited
    assert resolve("base").description == "shared"


def test_command_defaults_apply_defaults_only_where_the_option_exists(profiles_file):
    eff = command_defaults(resolve("child"), cli.build_parser())
    assert eff["run"] == {"db": "child.duckdb", "max_records": 10, "fixtures": True,
                          "retry_delay": 2.0, "dq_gate": True}
    assert eff["backfill"]["chunk"] == "week" and eff["backfill"]["max_records"] == 10
    assert eff["status"] == {"db": "child.duckdb"}  # no --max-records there
    assert "sources" not in eff  # `lakehouse sources` has no options


def test_unknown_profile_and_cycles(tmp_path):
    path = write(tmp_path, """
        profiles:
          a: {extends: b}
          b: {extends: a}
          c: {extends: missing}
    """)
    with pytest.raises(ProfileError, match="unknown profile 'x'; available: a, b, c"):
        resolve("x", path)
    with pytest.raises(ProfileError, match="extends cycle a -> b -> a"):
        resolve("a", path)
    with pytest.raises(ProfileError, match="unknown profile 'missing' \\(extended by 'c'\\)"):
        resolve("c", path)


@pytest.mark.parametrize("text, message", [
    ("profiles: {}\n", "no 'profiles' mapping"),
    ("nope: 1\n", "no 'profiles' mapping"),
    ("profiles:\n  a: 3\n", "must be a mapping"),
    ("profiles:\n  a: {colour: red}\n", "unknown keys \\['colour'\\]"),
    ("profiles:\n  a: {defaults: [1]}\n", "'defaults' must be a mapping"),
    ("profiles:\n  a: {commands: {run: 1}}\n", "commands.run must be a mapping"),
    ("profiles: [\n", "invalid YAML"),
])
def test_file_structure_errors(tmp_path, text, message):
    with pytest.raises(ProfileError, match=message):
        load_profiles(write(tmp_path, text))


def test_missing_file(tmp_path):
    with pytest.raises(ProfileError, match="profiles file not found"):
        load_profiles(tmp_path / "nope.yaml")


# --- validation against the parser ----------------------------------------------------


def _check(tmp_path, body):
    path = write(tmp_path, "profiles:\n  p:\n" + textwrap.indent(textwrap.dedent(body), "    "))
    return command_defaults(resolve("p", path), cli.build_parser())


@pytest.mark.parametrize("body, message", [
    ("commands: {teleport: {db: x}}", "unknown command\\(s\\) \\['teleport'\\]"),
    ("commands: {run: {colour: red}}", "command 'run' has no option 'colour'"),
    ("defaults: {colour: red}", "no command has option\\(s\\) \\['colour'\\]"),
    ("commands: {backfill: {chunk: year}}", "'year' is not one of day, week, month"),
    ("commands: {run: {max_records: lots}}", "invalid value 'lots'"),
    ("commands: {run: {dq_gate: 'yes'}}", "expected true or false"),
    ("commands: {run: {db: [a, b]}}", "expected a single value"),
    ("commands: {run: {alert_webhook: 'https://h/x'}}",
     "alert_webhook is a secret; set LAKEHOUSE_ALERT_WEBHOOK"),
    ("defaults: {alert_webhook: 'https://h/x'}", "is a secret"),
])
def test_invalid_values_are_rejected(tmp_path, body, message):
    with pytest.raises(ProfileError, match=message):
        _check(tmp_path, body)


def test_values_are_coerced_like_command_line_input(tmp_path):
    eff = _check(tmp_path, """
        commands:
          run: {max_records: "250", retry_delay: 3, sources: chicago_crimes, db: 7}
          dq: {alert_file: one.jsonl}
    """)
    assert eff["run"]["max_records"] == 250 and eff["run"]["retry_delay"] == 3.0
    assert eff["run"]["sources"] == ["chicago_crimes"]  # nargs="+" -> list
    assert eff["run"]["db"] == "7"
    assert eff["dq"]["alert_file"] == ["one.jsonl"]


def test_apply_checks_global_settings(tmp_path):
    parser = cli.build_parser()
    for body, message in [("log_level: LOUD", "log_level must be one of"),
                          ("log_json: 'yes'", "log_json must be true or false"),
                          ("sources_file: nowhere.yaml", "sources_file nowhere.yaml not found")]:
        path = write(tmp_path, f"profiles:\n  p:\n    {body}\n")
        with pytest.raises(ProfileError, match=message):
            apply(resolve("p", path), parser)


# --- precedence ----------------------------------------------------------------------


def test_profile_changes_defaults_and_the_command_line_still_wins(profiles_file):
    parser = cli.build_parser()
    apply(resolve("child"), parser)
    args = parser.parse_args(["run"])
    assert (args.db, args.max_records, args.fixtures, args.dq_gate) == (
        "child.duckdb", 10, True, True)
    assert (args.log_level, args.log_json) == ("WARNING", True)
    args = parser.parse_args(["--log-level", "DEBUG", "run", "--db", "mine.duckdb",
                              "--max-records", "99"])
    assert (args.db, args.max_records, args.log_level) == ("mine.duckdb", 99, "DEBUG")
    assert parser.parse_args(["ingest", "chicago_crimes"]).max_records == 10
    # without a profile, nothing changes
    plain = cli.build_parser().parse_args(["run"])
    assert (plain.db, plain.max_records, plain.fixtures) == ("data/lakehouse.duckdb", 5000,
                                                             False)


def test_selected_reads_the_flag_then_the_environment():
    assert selected(["--profile", "prod", "run"], env={}) == "prod"
    assert selected(["run"], env={"LAKEHOUSE_PROFILE": "dev"}) == "dev"
    assert selected(["--profile", "ci", "run"], env={"LAKEHOUSE_PROFILE": "dev"}) == "ci"
    assert selected(["run"], env={}) is None
    assert selected(["run"], env={"LAKEHOUSE_PROFILE": ""}) is None


def test_profiles_path_from_the_environment(tmp_path):
    assert profiles_path({}) == DEFAULT_PROFILES
    assert profiles_path({"LAKEHOUSE_PROFILES": str(tmp_path / "p.yaml")}) == tmp_path / "p.yaml"


# --- the shipped profiles ---------------------------------------------------------------


def test_repo_profiles_are_valid_and_describe_dev_prod_ci(monkeypatch):
    monkeypatch.delenv("LAKEHOUSE_PROFILES", raising=False)
    parser = cli.build_parser()
    assert list(load_profiles()) == ["dev", "prod", "ci"]
    for name in ("dev", "prod", "ci"):
        apply(resolve(name), cli.build_parser())  # raises if anything is invalid
    dev = command_defaults(resolve("dev"), parser)
    prod = command_defaults(resolve("prod"), parser)
    ci = command_defaults(resolve("ci"), parser)
    assert dev["run"]["fixtures"] is True and dev["run"]["db"] == "data/dev.duckdb"
    assert "fixtures" not in prod["run"] and prod["run"]["dq_gate"] is True
    assert prod["run"]["db"] == "data/lakehouse.duckdb" and resolve("prod").log_json
    assert ci["run"]["fixtures"] and ci["run"]["dq_gate"] and ci["run"]["alert_github"]
    raw = yaml.safe_load(DEFAULT_PROFILES.read_text())
    assert "http" not in json.dumps(raw)  # no URLs (webhooks) in the committed file


# --- CLI --------------------------------------------------------------------------------


@pytest.fixture
def in_tmp(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("LAKEHOUSE_PROFILE", raising=False)
    monkeypatch.delenv("LAKEHOUSE_PROFILES", raising=False)
    return tmp_path


def test_cli_dev_profile_runs_offline_into_the_dev_database(in_tmp, capsys, caplog):
    assert cli.main(["--profile", "dev", "run"]) == 0
    assert (in_tmp / "data" / "dev.duckdb").exists()
    assert not (in_tmp / "data" / "lakehouse.duckdb").exists()
    assert "Using profile dev" in caplog.text
    capsys.readouterr()
    assert cli.main(["--profile", "dev", "runs", "--json"]) == 0
    (row,) = json.loads(capsys.readouterr().out)
    assert row["trigger"] == "dev" and row["params"]["mode"] == "fixtures"


def test_cli_profile_from_the_environment_and_flag_override(in_tmp, capsys, monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_PROFILE", "dev")
    assert cli.main(["run", "--db", "other.duckdb", "--trigger", "mine"]) == 0
    assert (in_tmp / "other.duckdb").exists() and not (in_tmp / "data").exists()
    capsys.readouterr()
    assert cli.main(["runs", "--db", "other.duckdb", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["trigger"] == "mine"


def test_cli_rejects_an_invalid_profile(in_tmp, caplog, monkeypatch):
    assert cli.main(["--profile", "staging", "sources"]) == 1
    assert "unknown profile 'staging'; available: dev, prod, ci" in caplog.text
    bad = write(in_tmp, "profiles:\n  p: {commands: {run: {chunk: week}}}\n")
    monkeypatch.setenv("LAKEHOUSE_PROFILES", str(bad))
    assert cli.main(["--profile", "p", "sources"]) == 1
    assert "command 'run' has no option 'chunk'" in caplog.text


def test_cli_sources_file_from_the_profile(in_tmp, capsys, monkeypatch):
    sources = write(in_tmp, """
        sources:
          only_one:
            domain: d.org
            dataset_id: abcd-1234
            primary_key: id
    """, "sources.yaml")
    prof = write(in_tmp, f"profiles:\n  one: {{sources_file: {sources}}}\n")
    monkeypatch.setenv("LAKEHOUSE_PROFILES", str(prof))
    assert cli.main(["--profile", "one", "sources"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("only_one ") and "chicago_crimes" not in out


def test_cli_profiles_list_and_show(in_tmp, capsys):
    assert cli.main(["profiles"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert [ln.split()[0] for ln in lines] == ["dev", "prod", "ci"]
    assert lines[2].endswith("(extends dev)")
    assert cli.main(["profiles", "ci"]) == 0
    out = capsys.readouterr().out
    assert "extends: dev" in out
    assert any(ln.startswith("  run: ") and "alert_github=True" in ln and "db=ci.duckdb" in ln
               for ln in out.splitlines())
    assert cli.main(["profiles", "prod", "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["log_json"] is True and data["effective"]["run"]["dq_gate"] is True
    assert cli.main(["profiles", "--json"]) == 0
    assert set(json.loads(capsys.readouterr().out)) == {"dev", "prod", "ci"}
    assert cli.main(["profiles", "nope"]) == 1


def test_compose_live_pipeline_uses_the_prod_profile():
    compose = yaml.safe_load((Path(__file__).parents[1] / "docker-compose.yml").read_text())
    cmd = compose["services"]["pipeline"]["command"]
    assert cmd[:2] == ["--profile", "prod"]
    assert cli.build_parser().parse_args(cmd).profile == "prod"
