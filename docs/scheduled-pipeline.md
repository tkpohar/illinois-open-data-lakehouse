# Scheduled pipeline (GitHub Actions)

`.github/workflows/pipeline.yml` runs the whole pipeline every day on the offline sample
data, the same way it would run in production:

```bash
lakehouse run --fixtures --plan
lakehouse --log-json run --fixtures --db pipeline.duckdb --dq-gate --json-out run.json --summary summary.md
lakehouse dq --gold --db pipeline.duckdb --record
lakehouse checks report --db pipeline.duckdb --out dq-report.html
```

CI (`ci.yml`) runs on pushes and pull requests. This workflow runs on a **schedule**, so
something that breaks without a commit is still caught within a day. Examples are a new
release of DuckDB or another unpinned dependency, an expired date assumption, or a
change to the runner image.

## When it runs

- **Daily at 06:17 UTC** (`cron: "17 6 * * *"`). GitHub may start scheduled runs a few
  minutes late. In a public repository it also disables them after 60 days without
  repository activity.
- **On demand** from the Actions tab: *Scheduled pipeline → Run workflow*. The
  `full_refresh` input adds `--full-refresh`.

Only one run at a time (`concurrency`), with a 20-minute timeout. The job only reads
the repository (`permissions: contents: read`).

## What it produces

- **Job summary:** `lakehouse run --summary "$GITHUB_STEP_SUMMARY"` appends a table of
  steps (status, attempts, duration, detail) to the run's summary page.
- **Exit status:** the run step fails the job if any pipeline step fails, including a
  silver DQ-gate error (`--dq-gate`) or a gold check ([run](run.md)).
- **Artifact `pipeline-run`** (kept 14 days), uploaded even when the run fails:
  - `run.json`: every step's status, attempts, timings and errors (`--json-out`);
  - `dq-report.html`: the [data-quality report](dq-report.md), including the gold checks;
  - `crime-trends.md`, `311-response.md`, `taxi-demand.md` and `311-vs-crime.md`: the
    [crime-trends](analysis-crime-trends.md),
    [311 response-time](analysis-311-response.md),
    [taxi demand](analysis-taxi-demand.md) and
    [311 vs crime](analysis-311-vs-crime.md) analyses. They are missing when
    the pipeline failed before gold was built; those steps then fail too, saying gold is
    missing;
  - `dashboard.html`: the [dashboard](dashboard.md) of the same run;
  - `pipeline.duckdb`: the lakehouse itself, to inspect a failure locally
    (`duckdb pipeline.duckdb`).

Logs are JSON lines (`--log-json`) and carry the run id `gh-<run id>-<attempt>`. The
same id is stamped on the bronze rows, so a downloaded database ties back to its run.

## Live data

The workflow deliberately uses `--fixtures`: it needs no network access or
credentials, and its results are reproducible. To run against the live portals on a
schedule, drop `--fixtures` and add a `SOCRATA_APP_TOKEN` repository secret as an
`env:` entry on the run step. The pipeline already retries sources on network errors.

## Alerts

The run step passes `--alert-github`, so a failed run shows annotations on the workflow
summary, and sends alerts to the `LAKEHOUSE_ALERT_WEBHOOK` repository secret when it is
set (`LAKEHOUSE_ALERT_FORMAT=slack` as a repository variable for Slack). See
[alerting.md](alerting.md).
