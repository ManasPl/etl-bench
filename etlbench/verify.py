"""Checks after a dataset run: every partition loaded, and the warehouse holds exactly the
rows the loads reported (KNOWLEDGE.md section 8)."""

from __future__ import annotations

import asyncio

import asyncpg

from etlbench.config import Settings
from etlbench.sources import load_sources


async def _verify(source: str, dataset: str, run_id: int) -> dict:
    s = Settings()
    src = load_sources(s.sources_dir)[source]
    parts = src.dataset(dataset)
    conn = await asyncpg.connect(s.warehouse_url)
    try:
        problems, total = [], 0
        for p in parts:
            reported = await conn.fetchval(
                """SELECT rows_loaded FROM load_runs WHERE source = $1 AND partition_key = $2
                   ORDER BY finished_at DESC LIMIT 1""",
                source, p.key,
            )  # fmt: skip
            actual = await conn.fetchval(
                f"SELECT count(*) FROM {src.table} WHERE {src.time_column} >= $1 AND {src.time_column} < $2",
                p.start, p.end,
            )  # fmt: skip
            total += actual
            if reported is None or reported != actual:
                problems.append(f"{p.key}: load reported {reported}, warehouse has {actual}")
        if problems:
            raise AssertionError("; ".join(problems))
        return {"dataset": dataset, "run_id": run_id, "partitions": len(parts), "rows": total}
    finally:
        await conn.close()


def verify_run(source: str, dataset: str, run_id: int) -> dict:
    return asyncio.run(_verify(source, dataset, run_id))
