"""Every `lakehouse ...` command shown in the docs must parse with the real CLI.

Commands are taken from fenced ``bash`` code blocks in README.md and docs/*.md.
Continuation lines (``\\``) are joined, and shell plumbing (``&&``, ``|``, ``;``,
redirections, trailing ``# comments``) is stripped. Each command is then parsed with
``lakehouse.cli.build_parser()``; an unknown subcommand, unknown flag or invalid choice
fails the test, so the docs cannot drift from the CLI.
"""

import re
import shlex
from pathlib import Path

import pytest

from lakehouse.cli import build_parser

ROOT = Path(__file__).resolve().parents[1]
DOCS = sorted([ROOT / "README.md", *(ROOT / "docs").rglob("*.md")])
FENCE = re.compile(r"```bash\n(.*?)```", re.S)


def commands(md: Path) -> list[str]:
    out = []
    for block in FENCE.findall(md.read_text()):
        joined = re.sub(r"\\\n\s*", " ", block)
        for line in joined.splitlines():
            line = line.strip()
            for part in re.split(r"&&|\|\||;|\|", line):
                part = re.sub(r"\s+#.*$", "", part).strip()
                part = re.sub(r"\s\d?>\s*\S+", "", part).strip()  # redirections
                if part.startswith("lakehouse "):
                    out.append(part)
    return out


CASES = [(md, cmd) for md in DOCS for cmd in commands(md)]


def test_docs_contain_commands():
    assert len(CASES) > 50
    assert {md.name for md, _ in CASES} >= {"README.md", "data-quality.md", "dq-playbook.md"}


@pytest.mark.parametrize("md, cmd", CASES, ids=[f"{m.name}:{c}" for m, c in CASES])
def test_documented_command_parses(md, cmd):
    argv = shlex.split(cmd)[1:]
    try:
        build_parser().parse_args(argv)
    except SystemExit as exc:  # argparse error (or --help)
        pytest.fail(f"{md.relative_to(ROOT)}: `{cmd}` does not parse (exit {exc.code})")
