"""One partition, end to end (KNOWLEDGE.md sections 3-5).

extract_partition: download into the cache.
load_partition:    read → clean → COPY, all inside one transaction that first empties the
                   partition and finally rebuilds its aggregates. A crash anywhere before COMMIT
                   leaves the old data untouched; a retry produces the same result.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
import orjson

from etlbench.config import Settings
from etlbench.extract import Fetched, fetch
from etlbench.sources import Partition, Source, load_sources
from etlbench.transform import Cleaner, read_batches
from etlbench.warehouse import ensure_table_partition, setup, to_csv


@dataclass
class RunInfo:
    """Who is running this load (from dag-scheduler's task context, if any)."""

    dag: str | None = None
    run_id: int = 0
    try_number: int = 1


@dataclass
class LoadResult:
    source: str
    partition: str
    rows_read: int = 0
    rows_loaded: int = 0
    rejects: Counter = field(default_factory=Counter)
    read_s: float = 0.0
    clean_s: float = 0.0
    copy_s: float = 0.0
    aggregate_s: float = 0.0
    commit_s: float = 0.0
    file_bytes: int = 0


def cache_path(s: Settings, src: Source, p: Partition) -> Path:
    return Path(s.cache_dir) / src.name / src.file_name(p)


def extract_partition(source: str, key: str, settings: Settings | None = None) -> Fetched:
    s = settings or Settings()
    src = load_sources(s.sources_dir)[source]
    p = src.partition_of(key)
    return fetch(src.url_for(p), cache_path(s, src, p), s.user_agent)


async def load_partition(source: str, key: str, info: RunInfo | None = None, settings: Settings | None = None,
                         sources: dict[str, Source] | None = None) -> LoadResult:  # fmt: skip
    s = settings or Settings()
    info = info or RunInfo()
    sources = sources or load_sources(s.sources_dir)
    src = sources[source]
    p = src.partition_of(key)
    path = cache_path(s, src, p)
    if not path.exists():  # normally the extract task ran first; be robust if it didn't
        extract_partition(source, key, s)
    res = LoadResult(source, key, file_bytes=path.stat().st_size)
    started = datetime.now(UTC)

    conn = await asyncpg.connect(s.warehouse_url)
    progress = await asyncpg.connect(s.warehouse_url)  # outside the load transaction: visible live
    try:
        await setup(conn, sources, s)
        table, t_start, t_end = src.table_partition_for(p)
        await ensure_table_partition(conn, src, table, t_start, t_end)
        await progress.execute(
            """INSERT INTO task_progress(source, partition_key, run_id, try_number) VALUES ($1, $2, $3, $4)
               ON CONFLICT (source, partition_key, run_id, try_number)
               DO UPDATE SET rows_done = 0, state = 'running', updated_at = now()""",
            source, key, info.run_id, info.try_number,
        )  # fmt: skip
        cleaner = Cleaner(src, p)
        columns = src.output_columns

        tx = conn.transaction()
        await tx.start()
        try:
            # Two attempts at the same partition (a retry and the orphan of a killed worker) must not
            # interleave: TRUNCATE would lock them out, but DELETE only locks rows that already exist,
            # so both could delete, both insert, and the rows would be doubled. One lock per partition,
            # held until COMMIT, makes the second attempt wait and then redo the work (section 5).
            await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", f"{source}:{key}")
            # Empty this partition first: the whole table if the partitions line up, otherwise
            # just this partition's time range (section 5).
            if (t_start, t_end) == (p.start, p.end):
                await conn.execute(f"TRUNCATE {table}")
            else:
                await conn.execute(
                    f"DELETE FROM {table} WHERE {src.time_column} >= $1 AND {src.time_column} < $2", p.start, p.end
                )
            batches = read_batches(src, path, s.batch_rows, res.rejects)
            while True:
                t0 = time.perf_counter()
                df = next(batches, None)
                res.read_s += time.perf_counter() - t0
                if df is None:
                    break
                res.rows_read += len(df)
                t0 = time.perf_counter()
                good = cleaner.clean(df, res.rejects)
                data = to_csv(good)
                res.clean_s += time.perf_counter() - t0
                t0 = time.perf_counter()
                if len(good):
                    await conn.copy_to_table(table, source=_Bytes(data), columns=columns, format="csv")
                res.copy_s += time.perf_counter() - t0
                res.rows_loaded += len(good)
                await progress.execute(
                    """UPDATE task_progress SET rows_done = $5, updated_at = now()
                       WHERE source = $1 AND partition_key = $2 AND run_id = $3 AND try_number = $4""",
                    source, key, info.run_id, info.try_number, res.rows_read,
                )  # fmt: skip
            t0 = time.perf_counter()
            for a in src.aggregates:
                await conn.execute(f"DELETE FROM {a.table} WHERE {a.time_column} >= $1 AND {a.time_column} < $2",
                                   p.start, p.end)  # fmt: skip
                await conn.execute(a.refresh, p.start, p.end)
            res.aggregate_s = time.perf_counter() - t0
            t0 = time.perf_counter()
            await tx.commit()
            res.commit_s = time.perf_counter() - t0
        except BaseException:
            await tx.rollback()
            raise

        await progress.execute(
            """UPDATE task_progress SET state = 'committed', updated_at = now()
               WHERE source = $1 AND partition_key = $2 AND run_id = $3 AND try_number = $4""",
            source, key, info.run_id, info.try_number,
        )  # fmt: skip
        await conn.execute(
            """INSERT INTO load_runs(source, partition_key, dag, run_id, try_number, pid, file_bytes, rows_read,
                   rows_loaded, rejects, read_s, clean_s, copy_s, aggregate_s, commit_s, started_at)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)""",
            source, key, info.dag, info.run_id, info.try_number, os.getpid(), res.file_bytes, res.rows_read,
            res.rows_loaded, orjson.dumps(res.rejects).decode(), res.read_s, res.clean_s, res.copy_s,
            res.aggregate_s, res.commit_s, started,
        )  # fmt: skip
    finally:
        await conn.close()
        await progress.close()
    return res


class _Bytes:
    """A minimal file-like object over bytes for asyncpg's COPY (avoids an extra copy)."""

    def __init__(self, data: bytes):
        self._view, self._pos = memoryview(data), 0

    def read(self, n: int = -1) -> bytes:
        end = len(self._view) if n is None or n < 0 else min(len(self._view), self._pos + n)
        chunk = self._view[self._pos : end].tobytes()
        self._pos = end
        return chunk


def run_load(source: str, key: str, info: RunInfo | None = None) -> LoadResult:
    return asyncio.run(load_partition(source, key, info))
