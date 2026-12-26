from datetime import datetime
from pathlib import Path

import pytest

from etlbench.sources import SourceError, load_source, load_sources


def test_real_configs_load(sources_dir):
    s = load_sources(sources_dir)
    assert set(s) == {"taxi", "github"}
    assert s["taxi"].output_columns[-2:] == ["duration_min", "speed_mph"]
    assert s["github"].column_types["created_at"] == "timestamp"


def test_month_partitions_and_urls(sources_dir):
    taxi = load_sources(sources_dir)["taxi"]
    parts = taxi.dataset("taxi_2023_12m")
    assert [p.key for p in parts][:2] == ["2023-01", "2023-02"] and len(parts) == 12
    dec = parts[-1]
    assert (dec.start, dec.end) == (datetime(2023, 12, 1), datetime(2024, 1, 1))
    assert taxi.url_for(dec).endswith("yellow_tripdata_2023-12.parquet")
    assert taxi.table_partition_for(dec) == ("taxi_trips_2023_12", datetime(2023, 12, 1), datetime(2024, 1, 1))


def test_hour_partitions_urls_and_day_tables(sources_dir):
    gh = load_sources(sources_dir)["github"]
    week = gh.dataset("github_2025w37_1w")
    assert len(week) == 168
    p = gh.partition_of("2025-09-08T05")
    assert gh.url_for(p) == "https://data.gharchive.org/2025-09-08-5.json.gz"  # hour not zero-padded
    assert gh.table_partition_for(p) == ("github_events_2025_09_08", datetime(2025, 9, 8), datetime(2025, 9, 9))
    assert p.task_suffix == "2025_09_08_t05"


def test_feed_history_steps_one_week(sources_dir):
    gh = load_sources(sources_dir)["github"]
    parts = gh.dataset("github_feed_history")
    assert parts[0].key == "2025-09-10T14" and parts[-1].key == "2026-12-23T14"
    assert all((b.start - a.start).days == 7 for a, b in zip(parts, parts[1:], strict=False))


def test_scheduled_partition_applies_publication_lag(sources_dir):
    s = load_sources(sources_dir)
    assert s["taxi"].scheduled_partition(datetime(2026, 3, 1, 12)).key == "2026-01"
    assert s["taxi"].scheduled_partition(datetime(2026, 1, 1, 12)).key == "2025-11"  # across a year
    assert s["github"].scheduled_partition(datetime(2026, 12, 27, 0, 10)).key == "2026-12-26T23"


def test_bad_partition_key(sources_dir):
    with pytest.raises(SourceError):
        load_sources(sources_dir)["taxi"].partition_of("2023-13")


@pytest.mark.parametrize(
    "patch",
    [
        ("table: taxi_trips", "table: taxi trips; DROP TABLE x"),  # identifiers are validated
        ('type: "numeric(10,2)"', "type: money"),  # only known column types
        ("format: parquet", "format: xml"),
        ("time_column: pickup_at", "time_column: nope"),
    ],
)
def test_invalid_configs_rejected(tmp_path: Path, sources_dir, patch):
    text = (sources_dir / "taxi.yaml").read_text()
    assert patch[0] in text
    bad = tmp_path / "bad.yaml"
    bad.write_text(text.replace(patch[0], patch[1], 1))
    with pytest.raises(SourceError):
        load_source(bad)
