"""Backfill with date ranges (``lakehouse backfill``): windows, filters, bronze, CLI."""

import json
from dataclasses import dataclass
from datetime import date
from itertools import pairwise

import pytest

from lakehouse.cli import build_parser, main
from lakehouse.config import SourceConfig, load_sources
from lakehouse.fixtures import DEFAULT_FIXTURES, FIXTURE_FILES
from lakehouse.ingestion.socrata import SocrataClient
from lakehouse.orchestration.backfill import (
    BackfillError,
    BackfillOptions,
    Window,
    backfill_column,
    backfill_history,
    date_windows,
    in_window,
    plan_backfill,
    run_backfill,
    window_where,
)
from lakehouse.storage.bronze import BronzeStore

CRIMES = SourceConfig("chicago_crimes", "data.cityofchicago.org", "ijzp-q8t2", "id",
                      "updated_on", event_column="date")
NO_EVENT = SourceConfig("feed", "d.org", "abcd-1234", "id", "updated_on")
NO_COLUMNS = SourceConfig("bare", "d.org", "abcd-5678", "id")


def crimes_fixture():
    return json.loads((DEFAULT_FIXTURES / FIXTURE_FILES["chicago_crimes"]).read_text())


# --- windows -------------------------------------------------------------------------


def test_day_windows_cover_the_range_inclusive():
    ws = date_windows("2026-01-30", "2026-02-02", "day")
    assert [str(w) for w in ws] == ["2026-01-30", "2026-01-31", "2026-02-01", "2026-02-02"]
    assert ws[-1] == Window(date(2026, 2, 2), date(2026, 2, 3))


def test_week_windows_count_from_start_and_clip_the_last():
    ws = date_windows(date(2026, 1, 1), date(2026, 1, 17), "week")
    assert [(w.start.day, w.last_day.day) for w in ws] == [(1, 7), (8, 14), (15, 17)]


def test_month_windows_follow_calendar_months_across_a_year_and_leap_day():
    ws = date_windows("2023-12-15", "2024-03-10", "month")
    assert [str(w) for w in ws] == ["2023-12-15..2023-12-31", "2024-01-01..2024-01-31",
                                   "2024-02-01..2024-02-29", "2024-03-01..2024-03-10"]


def test_windows_are_contiguous_and_non_overlapping():
    ws = date_windows("2025-11-03", "2026-02-11", "week")
    assert ws[0].start == date(2025, 11, 3) and ws[-1].last_day == date(2026, 2, 11)
    assert all(a.end == b.start for a, b in pairwise(ws))


def test_single_day_range_is_one_window():
    assert date_windows("2026-01-01", "2026-01-01", "month") == [
        Window(date(2026, 1, 1), date(2026, 1, 2))]


@pytest.mark.parametrize("start, end, chunk, message", [
    ("2026-01-02", "2026-01-01", "day", "before start"),
    ("2026-01-01", "2026-01-02", "year", "chunk must be one of"),
    ("2026-13-01", "2026-12-31", "day", "invalid date"),
    ("yesterday", "2026-12-31", "day", "invalid date"),
])
def test_invalid_ranges_are_rejected(start, end, chunk, message):
    with pytest.raises(BackfillError, match=message):
        date_windows(start, end, chunk)


# --- columns and filters -------------------------------------------------------------


def test_backfill_column_prefers_the_event_column():
    assert backfill_column(CRIMES, "event") == "date"
    assert backfill_column(CRIMES, "updated") == "updated_on"
    assert backfill_column(NO_EVENT, "event") == "updated_on"  # falls back


def test_backfill_column_errors():
    with pytest.raises(BackfillError, match="no event_column or incremental_column"):
        backfill_column(NO_COLUMNS)
    with pytest.raises(BackfillError, match="by must be one of"):
        backfill_column(CRIMES, "created")
    bad = SourceConfig("x", "d.org", "abcd-1234", "id", event_column="date; drop")
    with pytest.raises(BackfillError, match="unsupported column name"):
        backfill_column(bad)


def test_window_where_is_a_half_open_soql_filter():
    w = Window(date(2026, 1, 1), date(2026, 2, 1))
    assert window_where("date", w) == (
        "date >= '2026-01-01T00:00:00' AND date < '2026-02-01T00:00:00'")
    assert window_where(":updated_at", w).startswith(":updated_at >= ")
    with pytest.raises(BackfillError):
        window_where("date' OR 1=1 --", w)


@pytest.mark.parametrize("value, expected", [
    ("2026-01-01T00:00:00.000", True),
    ("2026-01-31T23:59:59.999", True),
    ("2026-02-01T00:00:00.000", False),  # end is exclusive
    ("2025-12-31T23:59:59", False),
    ("2026-01-15", True),
    ("2026-01-15 08:00:00", True),
    ("2026-01-15T08:00:00.000Z", True),
    (None, False),
    ("", False),
])
def test_in_window(value, expected):
    assert in_window(value, Window(date(2026, 1, 1), date(2026, 2, 1))) is expected


def test_plan_lists_every_source_and_window():
    opts = BackfillOptions({"chicago_crimes": CRIMES, "feed": NO_EVENT},
                           "2026-01-01", "2026-02-15", fixtures_dir=DEFAULT_FIXTURES)
    plan = plan_backfill(opts)
    assert [(p.source, p.column, str(p.window)) for p in plan] == [
        ("chicago_crimes", "date", "2026-01-01..2026-01-31"),
        ("chicago_crimes", "date", "2026-02-01..2026-02-15"),
        ("feed", "updated_on", "2026-01-01..2026-01-31"),
        ("feed", "updated_on", "2026-02-01..2026-02-15"),
    ]


def test_options_validation():
    with pytest.raises(BackfillError, match="No sources"):
        BackfillOptions({}, "2026-01-01", "2026-01-02")
    with pytest.raises(BackfillError, match="max_records"):
        BackfillOptions({"c": CRIMES}, "2026-01-01", "2026-01-02", max_records=0)


# --- the Socrata client --------------------------------------------------------------


class _Resp:
    def __init__(self, data):
        self._data = data

    def raise_for_status(self):
        pass

    def json(self):
        return self._data


class _Session:
    def __init__(self):
        self.calls, self.headers = [], {}

    def get(self, url, params, timeout):
        self.calls.append(params)
        return _Resp([])


def test_client_sends_the_window_filter():
    client = SocrataClient(session=_Session())
    list(client.fetch(CRIMES, where="date >= 'a' AND date < 'b'"))
    assert client.session.calls[0]["$where"] == "(date >= 'a' AND date < 'b')"


def test_client_ands_the_window_with_since_and_keeps_the_plain_since_form():
    client = SocrataClient(session=_Session())
    list(client.fetch(CRIMES, since="2026-01-01T00:00:00", where="date < 'b'"))
    list(client.fetch(CRIMES, since="2026-01-01T00:00:00"))
    list(client.fetch(CRIMES))
    first, second, third = client.session.calls
    assert first["$where"] == "(date < 'b') AND updated_on > '2026-01-01T00:00:00'"
    assert second["$where"] == "updated_on > '2026-01-01T00:00:00'"
    assert "$where" not in third


# --- running a backfill --------------------------------------------------------------


@dataclass
class _Stats:
    requests: int = 1
    retries: int = 0
    rate_limited: int = 0
    waited_s: float = 0.0


class FakeClient:
    """Filters the crime fixture by the window, as the API would."""

    calls: list = []
    fail_windows: set = set()

    def __init__(self):
        self.stats = _Stats()

    def fetch(self, source, since=None, max_records=None, where=None):
        FakeClient.calls.append((source.name, since, max_records, where))
        lo, hi = (part.split("'")[1][:10] for part in where.split(" AND "))
        if lo in FakeClient.fail_windows:
            raise ConnectionError(f"portal down for {lo}")
        w = Window(date.fromisoformat(lo), date.fromisoformat(hi))
        rows = [r for r in crimes_fixture() if in_window(r.get("date"), w)]
        yield from rows[:max_records] if max_records else rows


@pytest.fixture(autouse=True)
def _reset_fake():
    FakeClient.calls, FakeClient.fail_windows = [], set()


@pytest.fixture
def store():
    s = BronzeStore(":memory:")
    yield s
    s.close()


def _opts(**kw):
    kw.setdefault("client_factory", FakeClient)
    return BackfillOptions({"chicago_crimes": CRIMES}, kw.pop("start", "2025-12-01"),
                           kw.pop("end", "2026-01-31"), **kw)


def test_backfill_loads_each_window_from_the_api(store):
    result = run_backfill(store, _opts(), backfill_id="bf1")
    assert result.ok and result.records == 5
    assert [(str(w.window), w.status, w.records) for w in result.windows] == [
        ("2025-12-01..2025-12-31", "success", 3), ("2026-01-01..2026-01-31", "success", 2)]
    assert [c[3] for c in FakeClient.calls] == [
        "date >= '2025-12-01T00:00:00' AND date < '2026-01-01T00:00:00'",
        "date >= '2026-01-01T00:00:00' AND date < '2026-02-01T00:00:00'"]
    assert all(c[1] is None for c in FakeClient.calls)  # never limited by the watermark
    assert store.count("chicago_crimes") == 5
    run_ids = store.con.execute(
        "SELECT DISTINCT run_id FROM bronze.chicago_crimes ORDER BY 1").fetchall()
    assert run_ids == [("bf1-chicago_crimes-20251201",), ("bf1-chicago_crimes-20260101",)]
    stats = store.con.execute(
        "SELECT api_requests FROM bronze._ingestion_log WHERE run_id LIKE 'bf1-%'").fetchall()
    assert stats == [(1,), (1,)]


def test_backfill_never_moves_the_incremental_watermark(store):
    run_backfill(store, _opts(), backfill_id="bf1")
    assert store.last_watermark("chicago_crimes") is None
    store.write("chicago_crimes", [{"id": "x", "updated_on": "2025-06-01T00:00:00.000"}],
                primary_key="id", incremental_column="updated_on", run_id="daily")
    run_backfill(store, _opts(force=True), backfill_id="bf2")
    # the backfilled records were updated in 2026, but the watermark stays where the
    # incremental run left it
    assert store.last_watermark("chicago_crimes") == "2025-06-01T00:00:00.000"


def test_rerun_skips_windows_already_loaded_and_force_reloads(store):
    run_backfill(store, _opts(end="2025-12-31"), backfill_id="bf1")
    second = run_backfill(store, _opts(), backfill_id="bf2")
    assert [(w.status, w.error) for w in second.windows] == [
        ("skipped", "already loaded by bf1"), ("success", None)]
    assert second.ok and len(FakeClient.calls) == 2
    third = run_backfill(store, _opts(force=True), backfill_id="bf3")
    assert [w.status for w in third.windows] == ["success", "success"]
    assert store.count("chicago_crimes") == 10  # bronze is append-only...
    assert len(store.latest("chicago_crimes")) == 5  # ...and __latest dedupes the keys


def test_windows_on_another_column_are_not_skipped(store):
    run_backfill(store, _opts(), backfill_id="bf1")
    again = run_backfill(store, _opts(by="updated"), backfill_id="bf2")
    assert [w.status for w in again.windows] == ["success", "success"]
    assert {w.column for w in again.windows} == {"updated_on"}


def test_failed_window_is_logged_and_the_rest_still_load(store):
    FakeClient.fail_windows = {"2025-12-01"}
    result = run_backfill(store, _opts(), backfill_id="bf1")
    assert not result.ok
    failed, ok = result.windows
    assert failed.status == "failed" and "ConnectionError: portal down" in failed.error
    assert ok.status == "success" and ok.records == 2
    assert "1 failed" in result.summary()
    # the failed window is retried by the next backfill, the loaded one is not
    FakeClient.fail_windows = set()
    retry = run_backfill(store, _opts(), backfill_id="bf2")
    assert [w.status for w in retry.windows] == ["success", "skipped"]


def test_fail_fast_stops_at_the_first_failure(store):
    FakeClient.fail_windows = {"2025-12-01"}
    result = run_backfill(store, _opts(fail_fast=True), backfill_id="bf1")
    assert [w.status for w in result.windows] == ["failed", "not_run"]
    assert result.windows[1].error == "stopped by fail_fast"
    assert len(FakeClient.calls) == 1


def test_window_at_the_cap_is_reported_as_truncated(store, caplog):
    result = run_backfill(store, _opts(max_records=2), backfill_id="bf1")
    assert [(w.records, w.truncated) for w in result.windows] == [(2, True), (2, True)]
    assert "2 truncated" in result.summary()
    assert "hit the 2-record cap" in caplog.text
    assert [c[2] for c in FakeClient.calls] == [2, 2]


def test_backfill_log_and_history(store):
    FakeClient.fail_windows = {"2026-01-01"}
    run_backfill(store, _opts(), backfill_id="bf1")
    rows = backfill_history(store, "chicago_crimes")
    assert {(r["window_start"], r["status"], r["records"]) for r in rows} == {
        (date(2025, 12, 1), "success", 3), (date(2026, 1, 1), "failed", 0)}
    assert all(r["backfill_id"] == "bf1" and r["column_name"] == "date" for r in rows)
    assert backfill_history(store, "other") == []


def test_fixture_backfill_filters_the_sample_files(store):
    sources = load_sources()
    opts = BackfillOptions(sources, "2025-12-31", "2026-01-03", chunk="day",
                           fixtures_dir=DEFAULT_FIXTURES)
    result = run_backfill(store, opts, backfill_id="bf1")
    loaded = {(w.source, w.window.start.isoformat()): w.records for w in result.windows}
    assert loaded[("chicago_crimes", "2025-12-31")] == 2
    assert loaded[("chicago_crimes", "2026-01-01")] == 2
    assert loaded[("chicago_311_requests", "2026-01-03")] == 2  # by created_date
    assert sum(n for (s, _), n in loaded.items() if s == "chicago_taxi_trips") == 0
    assert result.ok and result.records == 4 + 3


def test_no_client_and_no_fixtures_is_an_error(store):
    with pytest.raises(BackfillError, match="No API client"):
        run_backfill(store, _opts(client_factory=None))


def test_repo_config_has_an_event_column_for_every_source():
    sources = load_sources()
    assert {n: s.event_column for n, s in sources.items()} == {
        "chicago_crimes": "date",
        "chicago_311_requests": "created_date",
        "chicago_taxi_trips": "trip_start_timestamp",
        "illinois_urbana_arrests": "date_of_arrest",
    }


# --- CLI -----------------------------------------------------------------------------


def test_cli_parses_backfill_options():
    args = build_parser().parse_args(
        ["backfill", "--start", "2026-01-01", "--end", "2026-01-31", "--chunk", "week",
         "--by", "updated", "--sources", "chicago_crimes", "--fixtures", "--build"])
    assert (args.command, args.chunk, args.by, args.sources) == (
        "backfill", "week", "updated", ["chicago_crimes"])
    assert args.max_records == 50_000 and args.build


def test_cli_plan_prints_windows_without_touching_the_db(tmp_path, capsys):
    db = tmp_path / "x.duckdb"
    code = main(["backfill", "--start", "2026-01-30", "--end", "2026-02-01", "--chunk",
                 "day", "--sources", "chicago_crimes", "--plan", "--db", str(db)])
    out = capsys.readouterr().out.splitlines()
    assert code == 0 and not db.exists()
    assert out[0] == ("chicago_crimes 2026-01-30: date >= '2026-01-30T00:00:00' "
                      "AND date < '2026-01-31T00:00:00'")
    assert out[-1] == "3 windows"


@pytest.mark.parametrize("argv, message", [
    (["--start", "2026-01-02", "--end", "2026-01-01"], "before start"),
    (["--start", "2026-01-01"], "--start and --end are required"),
    (["--start", "2026-01-01", "--end", "2026-01-02", "--sources", "nope"], "Unknown source"),
])
def test_cli_rejects_bad_requests(argv, message, tmp_path, caplog):
    assert main(["backfill", "--db", str(tmp_path / "x.duckdb"), *argv]) == 1
    assert message in caplog.text


def test_cli_fixture_backfill_then_build(tmp_path, capsys):
    db = str(tmp_path / "bf.duckdb")
    argv = ["backfill", "--start", "2025-12-01", "--end", "2026-01-31", "--fixtures",
            "--db", db, "--backfill-id", "bf1"]
    assert main([*argv, "--build", "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] and payload["records"] == 9 and payload["build"]["ok"]
    assert [s["name"] for s in payload["build"]["steps"]] == ["silver", "gold",
                                                              "gold_checks"]
    store = BronzeStore(db)
    try:
        assert store.con.execute("SELECT count(*) FROM silver.crimes").fetchone()[0] == 5
        assert store.con.execute(
            "SELECT count(*) FROM gold.fact_service_requests").fetchone()[0] == 4
    finally:
        store.close()
    # a second run skips every window and still exits 0
    assert main(["backfill", "--start", "2025-12-01", "--end", "2026-01-31", "--fixtures",
                 "--db", db, "--sources", "chicago_crimes"]) == 0
    out = capsys.readouterr().out
    assert "2 windows (2 skipped), 0 records" in out
    assert main(["backfill", "--history", "--db", db, "--sources", "chicago_crimes"]) == 0
    history = capsys.readouterr().out
    assert "bf1 chicago_crimes date 2025-12-01..2026-01-01 [success] 3 records" in history


def test_cli_exits_1_and_skips_the_build_when_a_window_fails(tmp_path, capsys, monkeypatch):
    import lakehouse.cli as cli

    class Down:
        def __init__(self, **_):
            self.stats = None

        def fetch(self, *a, **k):
            raise ConnectionError("no route to portal")

    monkeypatch.setattr(cli, "SocrataClient", Down)
    code = main(["backfill", "--start", "2026-01-01", "--end", "2026-01-01", "--sources",
                 "chicago_crimes", "--db", str(tmp_path / "x.duckdb"), "--build"])
    out = capsys.readouterr().out
    assert code == 1
    assert "[failed] chicago_crimes 2026-01-01: ConnectionError: no route to portal" in out
    assert "build skipped" in out
