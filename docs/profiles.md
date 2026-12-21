# Config profiles (dev / prod)

A **profile** is a named set of CLI defaults in `config/profiles.yaml`. Select one per
command or per shell:

```bash
lakehouse --profile dev run                # offline sample data into data/dev.duckdb
lakehouse --profile prod run               # live APIs, DQ gate, JSON logs, larger caps
lakehouse --profile dev runs --stats       # every command uses the profile's database
lakehouse profiles                         # list the profiles
lakehouse profiles prod                    # what a profile sets, per command
```

```
LAKEHOUSE_PROFILE=prod lakehouse run       # same as --profile prod
```

Without a profile every command behaves exactly as before.

## Shipped profiles

| Setting | `dev` | `prod` | `ci` (extends `dev`) |
|---|---|---|---|
| database (`db`, every command) | `data/dev.duckdb` | `data/lakehouse.duckdb` | `ci.duckdb` |
| `run` data | fixtures (offline) | Socrata APIs | fixtures (offline) |
| `run --dq-gate` | off | on | on |
| `run --max-records` | 5000 (built-in) | 50000 | 5000 |
| `run` retries / first delay | 1 / 5 s | 3 / 60 s | 1 / 5 s |
| `run --trigger` (run history) | `dev` | `prod` | `ci` |
| `run --alert-github` | off | off | on |
| `backfill` | fixtures, 1000 per window | 50000 per window, monthly | as `dev` |
| `ingest --max-records` | 1000 | 50000 | 1000 |
| logs | text, `INFO` | JSON lines | text, `INFO` |

`lakehouse profiles <name>` prints the effective defaults for every command.

## The file

```yaml
profiles:
  prod:
    description: Scheduled runs against the live portals
    log_json: true                 # global --log-json
    log_level: INFO                # global --log-level
    sources_file: config/sources.yaml   # optional; relative to the repository root
    defaults:                      # every command that has the option
      db: data/lakehouse.duckdb
    commands:                      # one command, applied after `defaults`
      run:
        dq_gate: true
        max_records: 50000
  ci:
    extends: dev                   # inherit, then override
    commands:
      run: {alert_github: true}
```

- Keys under `defaults` and `commands.<command>` are option names with underscores
  (`max_records` for `--max-records`, `dq_gate` for `--dq-gate`). `lakehouse <command>
  --help` lists them.
- `extends` chains are merged from the root: a child's values override its parent's,
  per key and per command. Descriptions are not inherited.
- `LAKEHOUSE_PROFILES=/path/to/profiles.yaml` uses another file.

## Precedence

From strongest to weakest:

1. an option given on the command line (`--db mine.duckdb`);
2. the profile's `commands.<command>` value;
3. the profile's `defaults` value;
4. the same from the parent profile(s) (`extends`);
5. the built-in default.

A profile can switch a flag such as `--fixtures` **on**, but there is no `--no-fixtures`
to switch it off again for one command: use another profile (or none) for that.

## Validation

The selected profile is checked against the real command-line parser before anything
runs; any problem exits with status 1 and a message:

- unknown profile, `extends` target or cycle;
- unknown keys, commands or options (`command 'run' has no option 'chunk'`), and
  `defaults` keys that no command has;
- values outside an option's choices (`'year' is not one of day, week, month`), numbers
  that don't parse, non-boolean values for flags, lists for single-value options;
- an invalid `log_level`, or a `sources_file` that does not exist;
- **secrets**: `alert_webhook` is refused. Webhook URLs and the Socrata app token come
  from the environment (`LAKEHOUSE_ALERT_WEBHOOK`, `SOCRATA_APP_TOKEN`), never from a
  committed file.

Values are converted like command-line input: `max_records: "250"` becomes 250,
`sources: chicago_crimes` becomes a one-element list for `--sources`.

## Where profiles are used

- `docker compose --profile live up pipeline` runs `lakehouse --profile prod run`
  ([docker.md](docker.md)).
- The active profile is logged at startup (`Using profile prod (...)`), and the run's
  `--trigger` label appears in the run history ([run-history.md](run-history.md)).
