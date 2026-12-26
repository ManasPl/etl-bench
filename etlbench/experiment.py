"""Runs the experiments (KNOWLEDGE.md sections 6-8) and records each in `experiments`.

  python -m etlbench.experiment download    DATASET [--parallel 4]
  python -m etlbench.experiment concurrency DATASET [--levels 1,2,4,8,16,32]
  python -m etlbench.experiment size        DATASET... --concurrency N
  python -m etlbench.experiment chaos       DATASET [--concurrency 8] [--kill-every 20]

Each processing run restarts the dag-scheduler cluster with the wanted workers × slots, triggers
the dataset's DAG and waits for it. Files are downloaded beforehand, so runs measure processing,
not the network.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import random
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

import asyncpg
import orjson
import psutil

from etlbench.config import ROOT, Settings
from etlbench.pipeline import extract_partition
from etlbench.sources import load_sources

# Concurrency level → (workers, slots per worker).
SHAPES = {1: (1, 1), 2: (1, 2), 4: (1, 4), 8: (2, 4), 16: (4, 4), 32: (8, 4)}
LOG_DIR = ROOT / "data" / "logs"


def source_of(dataset: str):
    for src in load_sources(Settings().sources_dir).values():
        if dataset in src.datasets:
            return src
    sys.exit(f"unknown dataset {dataset!r}")


# ---- cluster control ----------------------------------------------------------------------------


class Cluster:
    def __init__(self, workers: int, slots: int):
        self.workers, self.slots = workers, slots
        self.proc: subprocess.Popen | None = None

    def __enter__(self):
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        log = open(LOG_DIR / f"cluster-{self.workers}x{self.slots}.log", "ab")
        self.proc = subprocess.Popen([str(ROOT / "run-cluster.sh"), str(self.workers), str(self.slots)],
                                     stdout=log, stderr=subprocess.STDOUT, start_new_session=True)  # fmt: skip
        time.sleep(6)
        return self

    def __exit__(self, *exc):
        os.killpg(self.proc.pid, signal.SIGTERM)
        try:
            self.proc.wait(30)
        except subprocess.TimeoutExpired:
            os.killpg(self.proc.pid, signal.SIGKILL)
        # Orphaned task processes (after kills) must not leak into the next run.
        for p in psutil.process_iter(["cmdline"]):
            if "dagsched.runner" in (p.info.get("cmdline") or []):
                p.kill()
        time.sleep(2)


async def _sched() -> asyncpg.Connection:
    return await asyncpg.connect(Settings().scheduler_url)


async def trigger_and_wait(dag: str, on_tick=None) -> dict:
    c = await _sched()
    try:
        for _ in range(60):  # the scheduler syncs DAGs on start
            try:
                if await c.fetchval("SELECT EXISTS (SELECT 1 FROM dags WHERE name = $1)", dag):
                    break
            except asyncpg.UndefinedTableError:
                pass
            await asyncio.sleep(1)
        await c.execute("UPDATE dags SET paused = true WHERE schedule IS NOT NULL")
        run_id = await c.fetchval(
            "INSERT INTO dag_runs(dag_name, logical_date, trigger) VALUES ($1, $2, 'manual') RETURNING id",
            dag, datetime.now(UTC),
        )  # fmt: skip
        t0 = time.monotonic()
        while (state := await c.fetchval("SELECT state FROM dag_runs WHERE id = $1", run_id)) not in (
            "success", "failed",
        ):  # fmt: skip
            if on_tick:
                on_tick(time.monotonic() - t0)
            await asyncio.sleep(0.5)
        r = await c.fetchrow("SELECT started_at, ended_at FROM dag_runs WHERE id = $1", run_id)
        attempts = await c.fetch(
            """SELECT ta.state, count(*) n FROM task_attempts ta JOIN task_instances ti ON ti.id = ta.ti_id
               WHERE ti.run_id = $1 GROUP BY 1""",
            run_id,
        )  # fmt: skip
        return {"run_id": run_id, "state": state, "started_at": r["started_at"], "ended_at": r["ended_at"],
                "attempts": {a["state"]: a["n"] for a in attempts}}  # fmt: skip
    finally:
        await c.close()


async def totals(run_id: int) -> dict:
    """Rows and bytes from this run's committed loads (last attempt per partition)."""
    c = await asyncpg.connect(Settings().warehouse_url)
    try:
        rows = await c.fetch(
            """SELECT DISTINCT ON (partition_key) partition_key, rows_read, rows_loaded, file_bytes
               FROM load_runs WHERE run_id = $1 ORDER BY partition_key, finished_at DESC""",
            run_id,
        )  # fmt: skip
        return {"partitions": len(rows), "rows_read": sum(r["rows_read"] for r in rows),
                "rows_loaded": sum(r["rows_loaded"] for r in rows), "file_bytes": sum(r["file_bytes"] for r in rows),
                "per_partition": {r["partition_key"]: r["rows_loaded"] for r in rows}}  # fmt: skip
    finally:
        await c.close()


async def record(kind: str, label: str, dataset: str, conc: int | None, shape, res: dict, t: dict, details: dict):
    c = await asyncpg.connect(Settings().warehouse_url)
    try:
        await c.execute(
            """INSERT INTO experiments(kind, label, dataset, concurrency, workers, slots, run_id, state, started_at,
                   ended_at, wall_s, partitions, rows_read, rows_loaded, file_bytes, details)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)""",
            kind, label, dataset, conc, shape[0] if shape else None, shape[1] if shape else None, res.get("run_id"),
            res["state"], res["started_at"], res["ended_at"], (res["ended_at"] - res["started_at"]).total_seconds(),
            t.get("partitions"), t.get("rows_read"), t.get("rows_loaded"), t.get("file_bytes"),
            orjson.dumps(details, default=str).decode(),
        )  # fmt: skip
    finally:
        await c.close()


def process(kind: str, label: str, dataset: str, conc: int, details: dict | None = None, on_tick=None) -> dict:
    shape = SHAPES[conc]
    with Cluster(*shape):
        res = asyncio.run(trigger_and_wait(dataset, on_tick))
    t = asyncio.run(totals(res["run_id"]))
    d = {"attempts": res["attempts"], "per_partition": t["per_partition"], **(details or {})}
    asyncio.run(record(kind, label, dataset, conc, shape, res, t, d))
    wall = (res["ended_at"] - res["started_at"]).total_seconds()
    print(f"{dataset} at {conc} ({shape[0]}x{shape[1]}): {res['state']} in {wall:.1f}s, "
          f"{t['rows_read']:,} rows read, {t['rows_read'] / wall:,.0f} rows/s, attempts {res['attempts']}")  # fmt: skip
    return {**res, **t, "wall": wall}


# ---- commands -----------------------------------------------------------------------------------


def cmd_download(dataset: str, parallel: int) -> None:
    src = source_of(dataset)
    parts = src.dataset(dataset)
    started = datetime.now(UTC)
    done = 0
    with ThreadPoolExecutor(parallel) as pool:
        for f in pool.map(lambda p: extract_partition(src.name, p.key), parts):
            done += 1
            how = "cached" if f.cached else f"{f.bytes / 1e6:.1f} MB in {f.seconds:.1f}s"
            print(f"[{done}/{len(parts)}] {f.path.name}: {how}")
    ended = datetime.now(UTC)
    total = sum(Path(extract_partition(src.name, p.key).path).stat().st_size for p in parts)
    res = {"state": "success", "started_at": started, "ended_at": ended}
    asyncio.run(record("download", f"download-{dataset}", dataset, parallel, None, res,
                       {"partitions": len(parts), "file_bytes": total}, {}))  # fmt: skip


def cmd_concurrency(dataset: str, levels: list[int]) -> None:
    label = f"concurrency-{dataset}-{datetime.now(UTC):%Y%m%dT%H%M}"
    for n in levels:
        process("concurrency", label, dataset, n)


def cmd_size(datasets: list[str], conc: int) -> None:
    label = f"size-{conc}-{datetime.now(UTC):%Y%m%dT%H%M}"
    for d in datasets:
        process("size", label, d, conc)


def cmd_chaos(dataset: str, conc: int, kill_every: float, seed: int) -> None:
    """A clean run, then the same run while SIGKILLing worker and task processes at random.
    Every partition must end with exactly the clean run's row count (section 8)."""
    label = f"chaos-{dataset}-{datetime.now(UTC):%Y%m%dT%H%M}"
    rng = random.Random(seed)
    clean = process("chaos", label, dataset, conc, {"phase": "clean"})
    kills: list[dict] = []
    next_kill = [kill_every]

    def tick(elapsed: float) -> None:
        if elapsed < next_kill[0]:
            return
        next_kill[0] += kill_every
        runners, workers = [], []
        for p in psutil.process_iter(["pid", "cmdline"]):
            cmd = p.info.get("cmdline") or []
            if "dagsched.runner" in cmd:
                runners.append(p)
            elif "dagsched.worker" in cmd:
                workers.append(p)
        target = "worker" if (workers and rng.random() < 0.5) or not runners else "task"
        pool = workers if target == "worker" else runners
        if not pool:
            return
        p = rng.choice(pool)
        try:
            p.kill()
            kills.append({"at_s": round(elapsed, 1), "what": target, "pid": p.pid})
            print(f"  SIGKILL {target} pid {p.pid} at {elapsed:.0f}s")
        except psutil.NoSuchProcess:
            pass

    chaotic = process("chaos", label, dataset, conc, {"phase": "kills", "kills": kills}, on_tick=tick)
    mismatches = {k: (v, chaotic["per_partition"].get(k)) for k, v in clean["per_partition"].items()
                  if chaotic["per_partition"].get(k) != v}  # fmt: skip
    ok = chaotic["state"] == "success" and not mismatches and chaotic["rows_loaded"] == clean["rows_loaded"]
    print(f"{len(kills)} kills; clean {clean['rows_loaded']:,} rows vs chaos {chaotic['rows_loaded']:,} rows: "
          f"{'IDENTICAL' if ok else f'MISMATCH {mismatches}'}")  # fmt: skip
    if not ok:
        sys.exit(1)


def main() -> None:
    ap = argparse.ArgumentParser(prog="etlbench.experiment")
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("download")
    d.add_argument("dataset")
    d.add_argument("--parallel", type=int, default=4)
    c = sub.add_parser("concurrency")
    c.add_argument("dataset")
    c.add_argument("--levels", default="1,2,4,8,16,32")
    s = sub.add_parser("size")
    s.add_argument("datasets", nargs="+")
    s.add_argument("--concurrency", type=int, required=True)
    k = sub.add_parser("chaos")
    k.add_argument("dataset")
    k.add_argument("--concurrency", type=int, default=8)
    k.add_argument("--kill-every", type=float, default=20)
    k.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    if a.cmd == "download":
        cmd_download(a.dataset, a.parallel)
    elif a.cmd == "concurrency":
        levels = [int(x) for x in a.levels.split(",")]
        if bad := [n for n in levels if n not in SHAPES]:
            sys.exit(f"levels must be among {sorted(SHAPES)}, not {bad}")
        cmd_concurrency(a.dataset, levels)
    elif a.cmd == "size":
        cmd_size(a.datasets, a.concurrency)
    else:
        cmd_chaos(a.dataset, a.concurrency, a.kill_every, a.seed)


if __name__ == "__main__":
    main()
