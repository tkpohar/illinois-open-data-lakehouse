"""Static checks of the Dockerfile, .dockerignore, docker-compose.yml and the CI job.

The image itself is built and run by the `docker` job in .github/workflows/ci.yml;
these tests keep the files consistent with the code without needing a Docker daemon.
"""

import fnmatch
import re
import shlex
from pathlib import Path

import pytest
import yaml

from lakehouse.cli import build_parser
from lakehouse.config import DEFAULT_CONFIG
from lakehouse.fixtures import DEFAULT_FIXTURES, FIXTURE_FILES
from lakehouse.reference import SEEDS_DIR
from lakehouse.storage.bronze import DEFAULT_DB

ROOT = Path(__file__).resolve().parents[1]


def instructions():
    """(INSTRUCTION, argument) pairs of the Dockerfile, continuation lines joined."""
    text = re.sub(r"\\\n\s*", " ", (ROOT / "Dockerfile").read_text())
    out = []
    for line in text.splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            word, _, rest = line.partition(" ")
            out.append((word.upper(), rest.strip()))
    return out


def args_of(name):
    return [rest for word, rest in instructions() if word == name]


def json_array(rest):
    return yaml.safe_load(rest)  # ["a", "b"] is valid YAML


def copies():
    """(sources, destination) of every COPY from the build context."""
    out = []
    for rest in args_of("COPY"):
        parts = shlex.split(rest)
        if any(p.startswith("--from") for p in parts):
            continue
        out.append((parts[:-1], parts[-1]))
    return out


def ignore_patterns():
    lines = (ROOT / ".dockerignore").read_text().splitlines()
    return [ln.strip() for ln in lines if ln.strip() and not ln.startswith("#")]


def ignored(path):
    """Docker's rule: the last matching pattern wins; '!' re-includes."""
    result = False
    for pattern in ignore_patterns():
        negate = pattern.startswith("!")
        pat = pattern.lstrip("!").rstrip("/")
        parts = path.split("/")
        prefixes = ["/".join(parts[: i + 1]) for i in range(len(parts))]
        if any(fnmatch.fnmatch(p, pat) or fnmatch.fnmatch(p, pat.replace("**/", ""))
               for p in prefixes):
            result = not negate
    return result


def compose():
    return yaml.safe_load((ROOT / "docker-compose.yml").read_text())


# --- Dockerfile ------------------------------------------------------------------------


def test_base_image_is_a_pinned_supported_python():
    (base,) = args_of("FROM")
    m = re.fullmatch(r"python:(\d+)\.(\d+)-slim", base)
    assert m, base
    assert (int(m[1]), int(m[2])) >= (3, 10)  # pyproject: requires-python >= 3.10


def test_every_copied_path_exists_and_is_in_the_build_context():
    for sources, _ in copies():
        for src in sources:
            assert (ROOT / src).exists(), src
            assert not ignored(src), f"{src} is excluded by .dockerignore"
    assert ignored(".git") and ignored("data") and ignored(".env")
    assert ignored("tests/test_docker.py") and not ignored("tests/fixtures")
    assert ignored("src/lakehouse/__pycache__")


def test_runtime_files_the_code_reads_are_copied_to_the_same_relative_place():
    copied = {src for sources, _ in copies() for src in sources}
    for needed in (DEFAULT_CONFIG.parent, SEEDS_DIR, DEFAULT_FIXTURES):
        rel = needed.relative_to(ROOT).as_posix()
        assert rel in copied, f"{rel} is read at runtime but not copied"
    for sources, dest in copies():
        if sources[0] in ("config", "seeds", "tests/fixtures", "src"):
            assert dest == f"./{sources[0]}", (sources, dest)
    for name in FIXTURE_FILES.values():
        assert (DEFAULT_FIXTURES / name).exists()


def test_editable_install_from_the_workdir_so_relative_paths_resolve():
    assert args_of("WORKDIR") == ["/app"]
    assert any(re.search(r"pip install -e \.(\s|$)", r) for r in args_of("RUN"))
    # pyproject's readme must be in the context for the install to build
    assert any("README.md" in s for s, _ in copies())


def test_runs_as_non_root_with_the_data_volume_writable():
    words = [w for w, _ in instructions()]
    assert words.index("USER") < words.index("ENTRYPOINT")
    (user,) = args_of("USER")
    assert user not in ("root", "0")
    assert json_array(args_of("VOLUME")[0]) == [f"/app/{DEFAULT_DB.parent}"]
    assert any("chown" in r and "/app/data" in r for r in args_of("RUN"))


def test_entrypoint_is_the_cli_and_the_default_command_parses():
    assert json_array(args_of("ENTRYPOINT")[0]) == ["lakehouse"]
    cmd = json_array(args_of("CMD")[0])
    args = build_parser().parse_args(cmd)
    assert args.command == "run" and args.fixtures  # offline by default


# --- docker-compose.yml -----------------------------------------------------------------


def test_compose_services_share_the_image_and_data_volume():
    data = compose()
    assert set(data["services"]) == {"demo", "report", "report-html", "pipeline",
                                     "lakehouse"}
    for name, svc in data["services"].items():
        assert svc["image"] == "illinois-open-data-lakehouse:latest", name
        assert svc["build"] == "."
        assert svc["volumes"] == ["lakehouse-data:/app/data"], name
    assert "lakehouse-data" in data["volumes"]


@pytest.mark.parametrize("service", ["demo", "report", "report-html", "pipeline",
                                     "lakehouse"])
def test_compose_commands_parse(service):
    cmd = compose()["services"][service]["command"]
    if cmd == ["--help"]:
        return
    build_parser().parse_args(cmd)


def test_compose_demo_chain_uses_one_database_in_the_volume():
    svcs = compose()["services"]
    parser = build_parser()
    dbs = {parser.parse_args(svcs[s]["command"]).db for s in ("demo", "report",
                                                               "report-html")}
    assert dbs == {"data/demo.duckdb"}
    assert parser.parse_args(svcs["demo"]["command"]).fixtures
    assert svcs["report"]["depends_on"] == {
        "demo": {"condition": "service_completed_successfully"}}
    assert svcs["report-html"]["depends_on"] == {
        "report": {"condition": "service_completed_successfully"}}
    out = parser.parse_args(svcs["report-html"]["command"]).out
    assert out.startswith("data/")  # lands in the volume


def test_compose_live_and_cli_services_are_opt_in():
    svcs = compose()["services"]
    assert svcs["pipeline"]["profiles"] == ["live"]
    assert svcs["lakehouse"]["profiles"] == ["cli"]
    assert not build_parser().parse_args(svcs["pipeline"]["command"]).fixtures
    for name in ("demo", "report", "report-html"):
        assert "profiles" not in svcs[name]  # `docker compose up` runs the demo


def test_compose_secrets_come_from_the_environment_only():
    for svc in compose()["services"].values():
        env = svc["environment"]
        assert set(env) == {"SOCRATA_APP_TOKEN", "LAKEHOUSE_ALERT_WEBHOOK",
                            "LAKEHOUSE_ALERT_FORMAT"}
        for key, value in env.items():
            assert value == f"${{{key}:-}}", (key, value)


# --- CI ---------------------------------------------------------------------------------


def test_ci_builds_and_runs_the_image():
    ci = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    runs = " ".join(s.get("run", "") for s in ci["jobs"]["docker"]["steps"])
    assert "docker build -t illinois-open-data-lakehouse:latest ." in runs
    assert "docker run --rm illinois-open-data-lakehouse:latest run --fixtures" in runs
    assert "docker compose up --no-build --abort-on-container-failure" in runs
    assert "docker compose config --quiet" in runs
