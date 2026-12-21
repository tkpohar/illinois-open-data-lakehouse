"""Config profiles: named sets of CLI defaults (``dev``, ``prod``, ...).

A profile lives in ``config/profiles.yaml`` and is selected with ``lakehouse --profile
NAME`` or the ``LAKEHOUSE_PROFILE`` environment variable. It changes **defaults only**:

* ``log_level`` / ``log_json``: the global logging options;
* ``sources_file``: the source configuration to load (default ``config/sources.yaml``);
* ``defaults``: option defaults for **every** command that has the option (e.g. ``db``);
* ``commands``: option defaults for one command (``run: {dq_gate: true}``), applied
  after ``defaults``;
* ``extends``: another profile whose settings are inherited and overridden.

Keys are argparse destinations (``max_records`` for ``--max-records``). Precedence, from
strongest: an option given on the command line, the profile's ``commands`` entry, its
``defaults``, the parent profile, the built-in default. Without a profile nothing
changes. Profiles are validated against the real parser: unknown commands or options,
values outside an option's choices, wrong types and secrets (webhook URLs, tokens) are
rejected. See ``docs/profiles.md``.
"""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

DEFAULT_PROFILES = Path(__file__).resolve().parents[2] / "config" / "profiles.yaml"
PROFILE_ENV = "LAKEHOUSE_PROFILE"
PROFILES_FILE_ENV = "LAKEHOUSE_PROFILES"

PROFILE_KEYS = {"description", "extends", "log_level", "log_json", "sources_file",
                "defaults", "commands"}
#: Options that must come from the environment, never from a committed file.
SECRET_OPTIONS = {"alert_webhook": "LAKEHOUSE_ALERT_WEBHOOK"}
LOG_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}


class ProfileError(ValueError):
    """The profiles file or a profile is invalid."""


@dataclass
class Profile:
    name: str
    description: str = ""
    log_level: str | None = None
    log_json: bool | None = None
    sources_file: str | None = None
    defaults: dict[str, Any] = field(default_factory=dict)
    commands: dict[str, dict[str, Any]] = field(default_factory=dict)
    chain: list[str] = field(default_factory=list)  # [self, parent, grandparent, ...]
    path: Path | None = None

    def sources_path(self) -> Path | None:
        """``sources_file`` resolved against the repository root (if relative)."""
        if not self.sources_file:
            return None
        p = Path(self.sources_file)
        return p if p.is_absolute() else DEFAULT_PROFILES.parents[1] / p

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "description": self.description,
                "extends": self.chain[1:], "log_level": self.log_level,
                "log_json": self.log_json, "sources_file": self.sources_file,
                "defaults": self.defaults, "commands": self.commands}


def profiles_path(env: dict[str, str] | None = None) -> Path:
    env = os.environ if env is None else env
    return Path(env[PROFILES_FILE_ENV]) if env.get(PROFILES_FILE_ENV) else DEFAULT_PROFILES


def load_profiles(path: Path | str | None = None) -> dict[str, dict[str, Any]]:
    """The raw ``profiles`` mapping of the file (structure checked, not values)."""
    path = Path(path) if path is not None else profiles_path()
    try:
        raw = yaml.safe_load(path.read_text()) or {}
    except FileNotFoundError:
        raise ProfileError(f"profiles file not found: {path}") from None
    except yaml.YAMLError as exc:
        raise ProfileError(f"{path}: invalid YAML: {exc}") from None
    profiles = raw.get("profiles") if isinstance(raw, dict) else None
    if not isinstance(profiles, dict) or not profiles:
        raise ProfileError(f"no 'profiles' mapping found in {path}")
    for name, spec in profiles.items():
        if not isinstance(spec, dict):
            raise ProfileError(f"profile {name!r} must be a mapping")
        unknown = set(spec) - PROFILE_KEYS
        if unknown:
            raise ProfileError(f"profile {name!r}: unknown keys {sorted(unknown)}")
        for key in ("defaults", "commands"):
            if not isinstance(spec.get(key, {}), dict):
                raise ProfileError(f"profile {name!r}: {key!r} must be a mapping")
        for cmd, opts in (spec.get("commands") or {}).items():
            if not isinstance(opts, dict):
                raise ProfileError(f"profile {name!r}: commands.{cmd} must be a mapping")
    return profiles


def resolve(name: str, path: Path | str | None = None) -> Profile:
    """``name`` with its ``extends`` chain merged (children override parents)."""
    path = Path(path) if path is not None else profiles_path()
    profiles = load_profiles(path)
    chain: list[str] = []
    current: str | None = name
    while current is not None:
        if current not in profiles:
            where = f" (extended by {chain[-1]!r})" if chain else ""
            raise ProfileError(f"unknown profile {current!r}{where}; "
                               f"available: {', '.join(profiles)}")
        if current in chain:
            raise ProfileError(f"profile {name!r}: extends cycle "
                               f"{' -> '.join([*chain, current])}")
        chain.append(current)
        current = profiles[current].get("extends")
    out = Profile(name, chain=chain, path=path)
    for item in reversed(chain):  # root first, so children override
        spec = profiles[item]
        for key in ("log_level", "log_json", "sources_file"):
            if key in spec:
                setattr(out, key, spec[key])
        out.defaults.update(spec.get("defaults") or {})
        for cmd, opts in (spec.get("commands") or {}).items():
            out.commands.setdefault(cmd, {}).update(opts)
    out.description = profiles[name].get("description", "")
    return out


# ------------------------------------------------------------------ the CLI parser


def subcommands(parser: argparse.ArgumentParser) -> dict[str, argparse.ArgumentParser]:
    for action in parser._actions:  # noqa: SLF001 - argparse has no public accessor
        if isinstance(action, argparse._SubParsersAction):  # noqa: SLF001
            return dict(action.choices)
    return {}


def _options(parser: argparse.ArgumentParser) -> dict[str, argparse.Action]:
    return {a.dest: a for a in parser._actions  # noqa: SLF001
            if a.option_strings and a.dest not in ("help",)}


def _coerce(where: str, action: argparse.Action, value: Any) -> Any:
    if value is None:
        return None
    if isinstance(action, argparse._StoreTrueAction | argparse._StoreFalseAction):  # noqa: SLF001
        if not isinstance(value, bool):
            raise ProfileError(f"{where}: expected true or false, got {value!r}")
        return value
    if isinstance(action, argparse._AppendAction) or action.nargs in ("+", "*"):  # noqa: SLF001
        values = value if isinstance(value, list) else [value]
        return [_coerce_one(where, action, v) for v in values]
    if isinstance(value, list | dict):
        raise ProfileError(f"{where}: expected a single value, got {value!r}")
    return _coerce_one(where, action, value)


def _coerce_one(where: str, action: argparse.Action, value: Any) -> Any:
    if action.type is not None and callable(action.type):
        try:
            value = action.type(value) if action.type in (int, float) else action.type(
                str(value))
        except (TypeError, ValueError, argparse.ArgumentTypeError) as exc:
            raise ProfileError(f"{where}: invalid value {value!r} ({exc})") from None
    elif isinstance(value, bool) or not isinstance(value, str | int | float):
        raise ProfileError(f"{where}: invalid value {value!r}")
    else:
        value = str(value)  # untyped options receive strings from the command line
    if action.choices is not None and value not in action.choices:
        raise ProfileError(f"{where}: {value!r} is not one of "
                           f"{', '.join(map(str, action.choices))}")
    return value


def command_defaults(profile: Profile, parser: argparse.ArgumentParser
                     ) -> dict[str, dict[str, Any]]:
    """The validated defaults the profile sets, per command."""
    subs = subcommands(parser)
    for key in [*profile.defaults, *(k for o in profile.commands.values() for k in o)]:
        if key in SECRET_OPTIONS:
            raise ProfileError(f"profile {profile.name!r}: {key} is a secret; set "
                               f"{SECRET_OPTIONS[key]} in the environment instead")
    unknown_cmds = set(profile.commands) - set(subs)
    if unknown_cmds:
        raise ProfileError(f"profile {profile.name!r}: unknown command(s) "
                           f"{sorted(unknown_cmds)}")
    used = set()
    out: dict[str, dict[str, Any]] = {}
    for cmd, sp in subs.items():
        opts = _options(sp)
        values = {}
        for key, value in profile.defaults.items():
            if key in opts:
                values[key] = _coerce(f"profile {profile.name!r}: defaults.{key} ({cmd})",
                                      opts[key], value)
                used.add(key)
        for key, value in profile.commands.get(cmd, {}).items():
            if key not in opts:
                raise ProfileError(f"profile {profile.name!r}: command {cmd!r} has no "
                                   f"option {key!r}")
            values[key] = _coerce(f"profile {profile.name!r}: commands.{cmd}.{key}",
                                  opts[key], value)
        if values:
            out[cmd] = values
    unused = set(profile.defaults) - used
    if unused:
        raise ProfileError(f"profile {profile.name!r}: no command has option(s) "
                           f"{sorted(unused)}")
    return out


def apply(profile: Profile, parser: argparse.ArgumentParser) -> dict[str, dict[str, Any]]:
    """Validate ``profile`` and set its defaults on ``parser``; returns them per command."""
    if profile.log_level is not None:
        if str(profile.log_level).upper() not in LOG_LEVELS:
            raise ProfileError(f"profile {profile.name!r}: log_level must be one of "
                               f"{', '.join(sorted(LOG_LEVELS))}")
        parser.set_defaults(log_level=str(profile.log_level))
    if profile.log_json is not None:
        if not isinstance(profile.log_json, bool):
            raise ProfileError(f"profile {profile.name!r}: log_json must be true or false")
        parser.set_defaults(log_json=profile.log_json)
    if profile.sources_file is not None and not profile.sources_path().exists():
        raise ProfileError(f"profile {profile.name!r}: sources_file "
                           f"{profile.sources_file} not found")
    per_command = command_defaults(profile, parser)
    subs = subcommands(parser)
    for cmd, values in per_command.items():
        subs[cmd].set_defaults(**values)
    return per_command


def selected(argv: list[str] | None, env: dict[str, str] | None = None) -> str | None:
    """The profile chosen by ``--profile`` (before the command) or ``LAKEHOUSE_PROFILE``."""
    env = os.environ if env is None else env
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--profile", default=None)
    args = list(argv) if argv is not None else None
    ns, _ = pre.parse_known_args(args)
    return ns.profile or env.get(PROFILE_ENV) or None
