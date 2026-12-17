# Backfills by date range

The daily pipeline (`lakehouse run`) is **incremental**: each source fetches only records
modified after its watermark, capped by `--max-records`. That never reaches history from
before the first run, or records skipped while a run was capped or failing.
`lakehouse backfill` reloads a date range explicitly, one window at a time:

```bash
lakehouse backfill --start 2024-01-01 --end 2024-06-30 --sources chicago_crimes --plan
lakehouse backfill --start 2024-01-01 --end 2024-06-30 --sources chicago_crimes
lakehouse backfill --start 2024-06-01 --end 2024-06-07 --chunk day --build
lakehouse backfill --start 2025-12-01 --end 2026-01-31 --fixtures --db lh.duckdb --build
lakehouse backfill --history
```

```
backfill backfill-20261217T034511Z
  [success] chicago_crimes 2025-12-01..2025-12-31: 3 records
  [success] chicago_crimes 2026-01-01..2026-01-31: 2 records
  [skipped] chicago_311_requests 2025-12-01..2025-12-31: already loaded by backfill-20261216T090000Z
  ...
8 windows (7 success, 1 skipped), 9 records
```

## How it works

1. **Windows.** `--start` and `--end` are both inclusive days. The range is split into
   `--chunk` windows: `day`, `week` (7 days counted from `--start`) or `month` (calendar
   months, the default). The first and last windows are clipped to the range. Every
   window is a half-open interval `[lo, hi)`, so windows never overlap or leave gaps.
2. **Column.** `--by event` (the default) filters on the source's `event_column` in
   `config/sources.yaml`, i.e. when the crime happened or the request was created.
   `--by updated` filters on the `incremental_column` instead (when the portal last
   modified the record). A source without an `event_column` falls back to its
   incremental column.

   | Source | `--by event` | `--by updated` |
   |---|---|---|
   | `chicago_crimes` | `date` | `updated_on` |
   | `chicago_311_requests` | `created_date` | `last_modified_date` |
   | `chicago_taxi_trips` | `trip_start_timestamp` | `trip_start_timestamp` |
   | `illinois_urbana_arrests` | `date_of_arrest` | `:updated_at` |

3. **Query.** Each window is one paged Socrata query with
   `$where=(<column> >= '<lo>T00:00:00' AND <column> < '<hi>T00:00:00')`. Timestamps are
   compared as the portal stores them (Chicago's floating timestamps are local time).
   The HTTP client's retries and rate-limit handling apply as usual
   ([rate-limits.md](rate-limits.md)).
4. **Bronze.** The records are appended to `bronze.<source>` like any ingestion run, with
   schema snapshots and drift detection, under the run id
   `<backfill id>-<source>-<YYYYMMDD of lo>`. The run is logged in
   `bronze._ingestion_log` **with a NULL watermark**. A backfill of crimes from 2020 that
   happen to have been updated yesterday therefore cannot move the watermark to
   yesterday and make the next incremental run skip everything modified in between.
5. **Log.** Every window is recorded in `bronze._backfill_log`:

   | Column | Meaning |
   |---|---|
   | `backfill_id` | `backfill-<UTC timestamp>` or `--backfill-id` |
   | `source`, `column_name` | what was loaded and which column was filtered |
   | `window_start`, `window_end` | the window, `window_end` exclusive |
   | `status` | `success` or `failed` |
   | `records`, `truncated` | records written; whether the window hit `--max-records` |
   | `run_id`, `error` | the bronze run id; the error of a failed window |
   | `started_at`, `finished_at` | UTC |

## Re-running and failures

- A window that already **succeeded** for the same source, column and bounds is
  **skipped** by later backfills, so an interrupted backfill is resumed by running the
  same command again. `--force` reloads those windows anyway. Windows with different
  bounds (e.g. a `day` window inside a loaded `month`) are not considered loaded.
- A **failed** window is logged and the backfill continues with the next one; it is
  retried by the next backfill. `--fail-fast` stops at the first failure and reports the
  remaining windows as `not_run`.
- The exit code is 1 if any window failed or did not run.

Reloading a window appends the records again; bronze is append-only, and the
`__latest` view keeps one row per key (see [bronze-dedupe.md](bronze-dedupe.md)). Run
`lakehouse dedupe <source>` afterwards to compact the duplicates if needed.

## Caps

`--max-records` (default 50,000) caps **each window**, not the whole backfill. A window
that reaches the cap is reported as `truncated` (in the output, the log and a warning):
use a smaller `--chunk` or raise the cap, then reload it with `--force`.

## Building silver and gold

Silver builds pick up new bronze rows by `ingested_at`
([silver-incremental.md](silver-incremental.md)), so backfilled records reach silver
and gold on the next `lakehouse run`. `--build` does it immediately: after a backfill
with no failed windows it runs the pipeline's `silver`, `gold` and `gold_checks` steps
([run.md](run.md)), and `--dq-gate` gates the silver builds on their DQ suites. The
build is skipped when a window failed.

## Offline

`--fixtures` filters the sample files in `tests/fixtures/` by the same windows instead of
calling the API (comparing the ISO timestamps as text), so a backfill can be tried and
tested without network access. The fixtures are small and synthetic: crimes and 311
requests fall in December 2025 and January 2026, taxi trips in June 2023, and Urbana
arrests in January to March 2023.

## Options

| Option | Default | Meaning |
|---|---|---|
| `--start`, `--end` | required | first and last day, inclusive (`YYYY-MM-DD`) |
| `--sources` | all | sources to backfill, one after another |
| `--chunk` | `month` | `day`, `week` or `month` windows |
| `--by` | `event` | `event` or `updated` column |
| `--max-records` | 50000 | cap per window |
| `--force` | off | reload windows that already succeeded |
| `--fail-fast` | off | stop at the first failed window |
| `--plan` | off | print the windows and filters without loading anything |
| `--build` | off | then run silver, gold and the gold checks |
| `--dq-gate` | off | with `--build`, gate silver on its DQ suites |
| `--fixtures`, `--fixtures-dir` | off | filter the sample files instead of the API |
| `--history` | off | list the logged windows (`--start`/`--end` not needed) |
| `--json` | off | print the result (and the build) as JSON |
| `--backfill-id` | generated | override the backfill id |

## Notes

- A backfill counts as an ingestion run for `lakehouse freshness` and
  `lakehouse status` (last run time). It does not change the data freshness, which is
  based on the watermark.
- Backfills have only been exercised offline (fake client and fixtures); the first real
  backfill against a portal is the end-to-end check of the date filters.
