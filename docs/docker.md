# Docker

The repository ships a `Dockerfile` for the `lakehouse` CLI and a `docker-compose.yml`
with an offline demo, the live pipeline and an ad-hoc CLI service.

```bash
docker compose up                                   # offline demo + gold checks + HTML report
docker compose cp report-html:/app/data/dq-report.html .
docker compose run --rm lakehouse runs --db data/demo.duckdb
docker compose --profile live up pipeline           # live Socrata APIs
docker compose down -v                              # remove containers and the data volume
```

```bash
docker build -t illinois-open-data-lakehouse .
docker run --rm illinois-open-data-lakehouse                     # = lakehouse run --fixtures
docker run --rm -v lakehouse-data:/app/data illinois-open-data-lakehouse status
```

## The image

| | |
|---|---|
| Base | `python:3.12-slim` |
| Entrypoint | `lakehouse`; arguments are CLI arguments (`docker run ... dq --gold`) |
| Default command | `run --fixtures`: the whole pipeline offline on the sample data |
| Working directory | `/app` (the default database is `/app/data/lakehouse.duckdb`) |
| Volume | `/app/data`: databases, reports, Parquet exports |
| User | `lakehouse` (uid 1000); only `/app/data` is writable |

The package is installed **editable** from `/app` (`pip install -e .`) because the code
finds `config/sources.yaml`, `seeds/` and `tests/fixtures/` relative to its source tree;
those three directories are copied next to `src/`, and nothing else from `tests/` or
`docs/` is in the image (`.dockerignore`). The dependency layer is rebuilt only when
`pyproject.toml`, `README.md` or `src/` change.

`lakehouse docs dictionary` / `docs erd` write into `docs/`, which is not in the image:
run those from a checkout.

## Compose services

| Service | Profile | Command | Database |
|---|---|---|---|
| `demo` | default | `run --fixtures --trigger compose` | `data/demo.duckdb` |
| `report` | default | `dq --gold --record` after `demo` succeeded | `data/demo.duckdb` |
| `report-html` | default | `checks report --out data/dq-report.html` after `report` | `data/demo.duckdb` |
| `pipeline` | `live` | `--profile prod run --trigger compose` against the Socrata APIs ([profiles](profiles.md)) | `data/lakehouse.duckdb` |
| `lakehouse` | `cli` | any command: `docker compose run --rm lakehouse <command>` | as given |

All services use the same image and the named volume `lakehouse-data` mounted at
`/app/data`, so the demo database, the live database, run history
([run-history.md](run-history.md)) and alert history persist between containers until
`docker compose down -v`.

### Environment

Compose passes these through from your shell or an `.env` file next to
`docker-compose.yml` (never commit it; `.env` is git-ignored):

| Variable | Used for |
|---|---|
| `SOCRATA_APP_TOKEN` | higher API rate limits ([rate-limits.md](rate-limits.md)) |
| `LAKEHOUSE_ALERT_WEBHOOK` | alert webhook URL ([alerting.md](alerting.md)) |
| `LAKEHOUSE_ALERT_FORMAT` | `json` or `slack` |

### Scheduling

The image runs one command and exits, so schedule it from outside, e.g. a host cron
entry:

```
17 6 * * * cd /path/to/repo && docker compose --profile live run --rm pipeline
```

or use the GitHub Actions workflow ([scheduled-pipeline.md](scheduled-pipeline.md)).

## CI

The `docker` job in `.github/workflows/ci.yml` validates the compose file, builds the
image, runs `lakehouse run --fixtures` in it, runs the compose demo with
`--abort-on-container-failure` and checks that the HTML report is in the volume.
`tests/test_docker.py` checks the files statically: copied paths exist and are not
excluded by `.dockerignore`, the runtime directories the code reads are copied to the
same relative place, the user is not root, and every command parses.

## Notes

- The live `pipeline` service has not been run from this project's automation (no
  network access to the portals there); the offline image and compose demo were built
  and run locally and in CI.
- Behind a TLS-intercepting proxy, `pip install` inside the build may fail with
  certificate errors; add the proxy's CA to the build (e.g. a `PIP_CERT` build step)
  in a local override rather than in the committed Dockerfile.
