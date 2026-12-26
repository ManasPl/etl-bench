"""Integration: real Postgres. The load must be idempotent, keep other partitions intact,
and leave the old data in place when it fails half-way (KNOWLEDGE.md section 5)."""

import asyncio
import gzip
from dataclasses import replace

import asyncpg
import orjson
import pytest

from etlbench import pipeline
from etlbench.config import Settings
from etlbench.pipeline import RunInfo, load_partition
from etlbench.sources import load_sources


def gh_hour(path, hour, n):
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wb") as fh:
        for i in range(n):
            ts = f"2025-09-08T{hour:02d}:{i % 60:02d}:00Z"
            e = {"id": str(hour * 1000 + i), "type": "WatchEvent", "created_at": ts,
                 "actor": {"login": f"u{i % 7}"}, "repo": {"name": f"r/{i % 5}"}, "payload": {}}  # fmt: skip
            fh.write(orjson.dumps(e) + b"\n")
    path.with_name(path.name + ".ok").write_text(str(path.stat().st_size))


@pytest.fixture
def env(tmp_path, warehouse, sources_dir):
    s = replace(Settings(), warehouse_url=warehouse, cache_dir=tmp_path, sources_dir=sources_dir, batch_rows=40)
    sources = {"github": load_sources(sources_dir)["github"]}  # no dimension download needed
    for h, n in [(5, 100), (6, 70)]:
        gh_hour(tmp_path / "github" / f"2025-09-08-{h}.json.gz", h, n)
    return s, sources


async def counts(url):
    c = await asyncpg.connect(url)
    try:
        rows = await c.fetch("SELECT extract(hour FROM created_at)::int, count(*) FROM github_events GROUP BY 1")
        return dict(rows), await c.fetchval("SELECT sum(events) FROM github_hourly")
    finally:
        await c.close()


async def test_reload_is_idempotent_and_hours_share_a_day_table(env):
    s, sources = env
    for key in ["2025-09-08T05", "2025-09-08T06", "2025-09-08T05", "2025-09-08T05"]:
        r = await load_partition("github", key, RunInfo("t", 1, 1), s, sources)
    assert r.rows_loaded == 100
    by_hour, agg = await counts(s.warehouse_url)
    assert by_hour == {5: 100, 6: 70} and agg == 170


async def test_concurrent_loads_of_same_partition_serialise(env):
    s, sources = env
    await asyncio.gather(*(load_partition("github", "2025-09-08T05", RunInfo("t", 1, i), s, sources) for i in range(4)))
    assert (await counts(s.warehouse_url)) == ({5: 100}, 100)


async def test_failure_mid_load_keeps_previous_data(env, monkeypatch):
    s, sources = env
    await load_partition("github", "2025-09-08T05", RunInfo("t", 1, 1), s, sources)
    real = pipeline.to_csv
    calls = {"n": 0}

    def boom(df):
        calls["n"] += 1
        if calls["n"] == 2:  # after one batch was already COPied
            raise RuntimeError("killed mid-load")
        return real(df)

    monkeypatch.setattr(pipeline, "to_csv", boom)
    with pytest.raises(RuntimeError):
        await load_partition("github", "2025-09-08T05", RunInfo("t", 2, 1), s, sources)
    assert (await counts(s.warehouse_url)) == ({5: 100}, 100)
