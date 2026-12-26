"""Samples the machine once a second into metrics_samples (KNOWLEDGE.md section 7).

Counts dag-scheduler task processes (python -m dagsched.runner) so the charts can show how
many tasks were really running at each moment, next to CPU, memory and disk."""

from __future__ import annotations

import asyncio
import signal
from datetime import UTC, datetime

import asyncpg
import psutil

from etlbench.config import Settings


def _task_procs() -> int:
    n = 0
    for p in psutil.process_iter(["cmdline"]):
        cmd = p.info.get("cmdline") or []
        if "dagsched.runner" in cmd:
            n += 1
    return n


async def run(interval: float = 1.0) -> None:
    s = Settings()
    conn = await asyncpg.connect(s.warehouse_url)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    psutil.cpu_percent(percpu=True)  # first call primes the counters
    last = psutil.disk_io_counters()
    try:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), interval)
            except TimeoutError:
                pass
            cpu = psutil.cpu_percent(percpu=True)
            vm, sw, io = psutil.virtual_memory(), psutil.swap_memory(), psutil.disk_io_counters()
            rows = await conn.fetchval("SELECT coalesce(sum(rows_done), 0) FROM task_progress")
            await conn.execute(
                """INSERT INTO metrics_samples(ts, cpu, mem_used, mem_total, swap_used, disk_read, disk_write,
                       task_procs, rows_done) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                   ON CONFLICT (ts) DO NOTHING""",
                datetime.now(UTC), cpu, vm.total - vm.available, vm.total, sw.used,
                io.read_bytes - last.read_bytes, io.write_bytes - last.write_bytes, _task_procs(), rows,
            )  # fmt: skip
            last = io
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(run())
