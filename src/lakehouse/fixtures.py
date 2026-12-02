"""Load the offline test fixtures into a lakehouse, as if they had been ingested.

Used by CI to run the whole pipeline (bronze → seeds → silver → data quality) on known
data without touching the network. Each fixture is written through the normal
``BronzeStore.write`` path with the source's configured primary key and incremental
column, so watermarks, schema snapshots and ``__latest`` views exist exactly as after a
real ingestion. See ``docs/ci-data-quality.md``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path

from lakehouse.config import SourceConfig, load_sources
from lakehouse.logging_setup import run_context
from lakehouse.storage.bronze import BronzeStore

DEFAULT_FIXTURES = Path(__file__).resolve().parents[2] / "tests" / "fixtures"

#: Source name -> fixture file.
FIXTURE_FILES: dict[str, str] = {
    "chicago_crimes": "chicago_crimes_sample.json",
    "chicago_311_requests": "chicago_311_sample.json",
    "chicago_taxi_trips": "chicago_taxi_sample.json",
    "illinois_urbana_arrests": "illinois_urbana_arrests_sample.json",
}


def load_fixtures(
    store: BronzeStore,
    fixtures_dir: Path | str = DEFAULT_FIXTURES,
    sources: Mapping[str, SourceConfig] | None = None,
) -> dict[str, int]:
    """Write every fixture into bronze; returns records written per source."""
    sources = load_sources() if sources is None else sources
    fixtures_dir = Path(fixtures_dir)
    missing = [s for s in FIXTURE_FILES if s not in sources]
    if missing:
        raise ValueError(f"fixtures for unconfigured source(s): {missing}")
    written = {}
    with run_context("fixtures"):
        for name, filename in FIXTURE_FILES.items():
            path = fixtures_dir / filename
            if not path.exists():
                raise FileNotFoundError(f"fixture {path} not found")
            src = sources[name]
            records = json.loads(path.read_text())
            written[name] = store.write(
                name, records, primary_key=src.primary_key,
                incremental_column=src.incremental_column,
            )
    return written
