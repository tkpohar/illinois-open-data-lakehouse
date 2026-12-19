# Alerting

`lakehouse run` and `lakehouse dq` raise **alerts** when something goes wrong and send
them to the configured **sinks**. A successful run, or a check run without failures,
sends nothing.

```bash
lakehouse run --alert-webhook https://hooks.slack.com/services/... --alert-format slack
lakehouse run --alert-file alerts.jsonl
lakehouse dq --gold --alert-github
lakehouse dq --alert-warnings --alert-file alerts.jsonl
LAKEHOUSE_ALERT_WEBHOOK=https://example.org/hook lakehouse run --fixtures
```

## When alerts fire

| Kind | Severity | Raised by | When |
|---|---|---|---|
| `pipeline_failed` | error | `lakehouse run` | any step failed, was blocked by a failed upstream step, or did not run (`--fail-fast`) |
| `dq_failure` | error | `lakehouse run` | the failure is a data-quality one: the `gold_checks` step failed, or the `silver` step failed on the DQ gate (`--dq-gate`, `DataQualityError`). Sent in addition to `pipeline_failed` |
| `dq_failure` | error | `lakehouse dq` | an error-severity expectation failed. With `--baseline`, only **new** findings compared with the baseline alert |
| `dq_warning` | warning | `lakehouse dq --alert-warnings` | a warning-severity expectation failed |

One alert covers all failed steps or checks of a run (at most 10 are listed in the
message, the rest are summarized; `details` keeps them all). Each alert has a `kind`,
`severity`, `title`, `message`, `run_id` (for pipeline runs), `source` (`run` or `dq`),
`details` and `created_at` (UTC).

## Sinks

| Sink | Option | What it does |
|---|---|---|
| log | always on | an `ERROR` (or `WARNING`) log record `ALERT <kind>: <title>`, with `--log-json` too |
| file | `--alert-file PATH` (repeatable) | appends one JSON object per line |
| webhook | `--alert-webhook URL` (repeatable) or `$LAKEHOUSE_ALERT_WEBHOOK` | HTTP POST, 10 s timeout |
| GitHub | `--alert-github` | `::error` / `::warning` workflow commands, shown as annotations on the Actions run |

`--no-alerts` turns all of them off, including the log line.

### Webhook payloads

`--alert-format` (or `$LAKEHOUSE_ALERT_FORMAT`; default `json`) chooses the body:

- `json`: the alert itself, e.g.
  ```json
  {"kind": "pipeline_failed", "severity": "error", "title": "Pipeline lakehouse failed",
   "message": "1 failed, 3 upstream_failed in 0.84s.\n- ingest_chicago_crimes: ...",
   "run_id": "gh-123-1", "source": "run", "details": {"failed_steps": ["ingest_chicago_crimes"], ...},
   "created_at": "2026-12-19T06:17:42Z"}
  ```
- `slack`: `{"text": ":rotating_light: *Pipeline lakehouse failed* (run `gh-123-1`)\n..."}`,
  which Slack incoming webhooks and compatible services (Mattermost, Discord's
  `/slack` endpoint, ...) accept.

Webhook URLs usually contain a secret token, so they are never written to logs, error
messages or `ops.alerts` (sinks are named `webhook:json` / `webhook:slack` there).
Pass them through the environment rather than the command line where possible.

## Failures of the alerting itself

A sink that fails (unreachable webhook, HTTP error status, unwritable file) is logged
as a warning and recorded; the other sinks still get the alert, and the command's exit
code is the same as without alerting. A misconfigured sink (a webhook URL that is not
`http(s)://`) is rejected **before** the run starts, with exit code 1.

## History

Alerts are stored in `ops.alerts` in the database the command ran against:

| Column | Meaning |
|---|---|
| `created_at`, `kind`, `severity`, `source`, `run_id`, `title`, `message` | the alert |
| `details` | JSON: failed steps and their errors, or the failed checks |
| `delivered_to` | sinks that accepted it, e.g. `[log, webhook:slack]` |
| `failed_sinks` | JSON: sink -> error for sinks that did not |

Together with the run history ([run-history.md](run-history.md)) this answers "what
failed, when, and who was told".

## In the scheduled workflow

The [scheduled pipeline](scheduled-pipeline.md) runs `lakehouse run ... --alert-github`,
so a failed run shows its alerts as annotations on the workflow run summary. To also
get a chat message, add a repository secret `LAKEHOUSE_ALERT_WEBHOOK` (and, for Slack,
a repository variable `LAKEHOUSE_ALERT_FORMAT=slack`); the workflow passes both to the
run step. Without them, nothing else changes.

## Notes

- With `--json`, `--alert-github` writes its annotations to the same standard output;
  use `--json-out` (as the workflow does) when you need clean JSON.
- Alerts are only raised by `lakehouse run` and `lakehouse dq`; freshness, anomalies and
  backfills are not wired in yet.
- Sending to a real webhook has only been tested against a fake HTTP session.
