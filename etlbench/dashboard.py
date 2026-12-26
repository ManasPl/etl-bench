"""Performance dashboard on :8004 (KNOWLEDGE.md section 7). Read-only JSON over the warehouse's
etl-bench tables, plus one static page drawing it with Chart.js.

  uvicorn etlbench.dashboard:app --port 8004
"""

from __future__ import annotations

from collections import Counter
from contextlib import asynccontextmanager
from pathlib import Path

import asyncpg
import orjson
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, Response

from etlbench.config import Settings
from etlbench.sources import load_sources

STATIC = Path(__file__).resolve().parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await asyncpg.create_pool(Settings().warehouse_url, min_size=1, max_size=4)
    app.state.sched = await asyncpg.create_pool(Settings().scheduler_url, min_size=1, max_size=2)
    yield
    await app.state.pool.close()
    await app.state.sched.close()


app = FastAPI(title="etl-bench dashboard", lifespan=lifespan)


def j(data) -> Response:
    return Response(orjson.dumps(data, default=str), media_type="application/json")


async def q(sql: str, *args) -> list[dict]:
    async with app.state.pool.acquire() as c:
        return [dict(r) for r in await c.fetch(sql, *args)]


@app.get("/")
async def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/live")
async def live(minutes: int = Query(10, ge=1, le=240)):
    rows = await q(
        """SELECT ts, cpu, mem_used, mem_total, swap_used, disk_read, disk_write, task_procs, rows_done
           FROM metrics_samples WHERE ts > now() - make_interval(mins => $1) ORDER BY ts""",
        minutes,
    )
    out, prev = [], None
    for r in rows:
        rate = 0.0
        if prev is not None:
            dt = (r["ts"] - prev["ts"]).total_seconds()
            rate = max(0.0, (r["rows_done"] - prev["rows_done"]) / dt) if dt > 0 else 0.0
        out.append({
            "ts": r["ts"], "cpu_avg": sum(r["cpu"]) / len(r["cpu"]), "cpu": r["cpu"],
            "mem_gb": r["mem_used"] / 1e9, "mem_total_gb": r["mem_total"] / 1e9,
            "swap_gb": r["swap_used"] / 1e9, "disk_write_mb": r["disk_write"] / 1e6,
            "task_procs": r["task_procs"], "rows_per_s": rate,
        })  # fmt: skip
        prev = r
    running = await q(
        """SELECT source, partition_key, rows_done, updated_at FROM task_progress
           WHERE state = 'running' AND updated_at > now() - interval '2 minutes' ORDER BY partition_key"""
    )
    return j({"samples": out, "running": running})


async def _latest_label(kind: str) -> list[dict]:
    return await q(
        """SELECT * FROM experiments WHERE kind = $1 AND label = (
             SELECT label FROM experiments WHERE kind = $1 ORDER BY ended_at DESC LIMIT 1)
           ORDER BY started_at""",
        kind,
    )


@app.get("/api/concurrency")
async def concurrency():
    """Latest sweep per dataset, with speed-up and efficiency against its 1-at-a-time run."""
    rows = await q(
        """SELECT DISTINCT ON (dataset, concurrency) dataset, label, concurrency, workers, slots, wall_s,
                  rows_read, rows_loaded, file_bytes, state, run_id, details->'attempts' attempts
           FROM experiments WHERE kind = 'concurrency' ORDER BY dataset, concurrency, ended_at DESC"""
    )
    base = {r["dataset"]: r["wall_s"] for r in rows if r["concurrency"] == 1}
    for r in rows:
        b = base.get(r["dataset"])
        r["speedup"] = b / r["wall_s"] if b else None
        r["efficiency"] = r["speedup"] / r["concurrency"] if b else None
        r["rows_per_s"] = r["rows_read"] / r["wall_s"] if r["rows_read"] else None
    stages = await q(
        """SELECT e.dataset, e.concurrency, avg(l.read_s) read_s, avg(l.clean_s) clean_s, avg(l.copy_s) copy_s,
                  avg(l.aggregate_s) aggregate_s, avg(l.commit_s) commit_s
           FROM experiments e JOIN load_runs l ON l.run_id = e.run_id
           WHERE e.kind = 'concurrency' GROUP BY 1, 2 ORDER BY 1, 2"""
    )
    return j({"runs": rows, "stages": stages})


@app.get("/api/size")
async def size():
    rows = await _latest_label("size")
    for r in rows:
        r["rows_per_s"] = r["rows_read"] / r["wall_s"] if r["rows_read"] else None
        r["mb_per_s"] = r["file_bytes"] / 1e6 / r["wall_s"] if r["file_bytes"] else None
        r.pop("details", None)
    return j(rows)


@app.get("/api/chaos")
async def chaos():
    rows = await _latest_label("chaos")
    for r in rows:
        r["details"] = orjson.loads(r["details"])
    return j(rows)


@app.get("/api/rejects")
async def rejects():
    """Rejected rows by reason, over the latest load of every partition."""
    rows = await q(
        """SELECT DISTINCT ON (source, partition_key) source, rows_read, rows_loaded, rejects
           FROM load_runs ORDER BY source, partition_key, finished_at DESC"""
    )
    out: dict[str, dict] = {}
    for r in rows:
        s = out.setdefault(r["source"], {"rows_read": 0, "rows_loaded": 0, "reasons": Counter()})
        s["rows_read"] += r["rows_read"]
        s["rows_loaded"] += r["rows_loaded"]
        s["reasons"].update(orjson.loads(r["rejects"]))
    return j({k: {**v, "reasons": v["reasons"].most_common()} for k, v in out.items()})


@app.get("/api/feed")
async def feed():
    """One sample hour a week since Sept 2025: how big the public GitHub feed is (section 3)."""
    src = load_sources(Settings().sources_dir).get("github")
    if not src or "github_feed_history" not in src.datasets:
        return j([])
    keys = [p.key for p in src.dataset("github_feed_history")]
    return j(await q(
        """SELECT DISTINCT ON (partition_key) partition_key, rows_read, file_bytes
           FROM load_runs WHERE source = 'github' AND partition_key = ANY($1)
           ORDER BY partition_key, finished_at DESC""",
        keys,
    ))  # fmt: skip


@app.get("/api/experiments")
async def experiments():
    return j(await q(
        """SELECT id, kind, label, dataset, concurrency, workers, slots, state, started_at, wall_s, partitions,
                  rows_read, rows_loaded, file_bytes FROM experiments ORDER BY started_at DESC LIMIT 200"""
    ))  # fmt: skip


@app.get("/api/timeline")
async def timeline(run_id: int | None = None):
    """Every task attempt of one experiment run, packed into lanes: one lane per slot a worker
    was using at once. Shows parallelism, stragglers, and retries after kills."""
    runs = await q(
        """SELECT id, run_id, kind, dataset, concurrency, details->>'phase' phase, started_at FROM experiments
           WHERE run_id IS NOT NULL ORDER BY started_at DESC LIMIT 50"""
    )
    if run_id is None and runs:
        run_id = runs[0]["run_id"]
    async with app.state.sched.acquire() as c:
        rows = [dict(r) for r in await c.fetch(
            """SELECT ti.task_id, ta.try_number, ta.state, w.name worker, ta.started_at,
                      coalesce(ta.ended_at, now()) ended_at, dr.started_at run_start
               FROM task_attempts ta JOIN task_instances ti ON ti.id = ta.ti_id
               JOIN dag_runs dr ON dr.id = ti.run_id JOIN workers w ON w.id = ta.worker_id
               WHERE ti.run_id = $1 ORDER BY w.name, ta.started_at""",
            run_id,
        )] if run_id else []  # fmt: skip
    lanes: dict[str, list] = {}
    for r in rows:
        free = lanes.setdefault(r["worker"], [])
        i = next((k for k, end in enumerate(free) if end <= r["started_at"]), len(free))
        if i == len(free):
            free.append(r["ended_at"])
        else:
            free[i] = r["ended_at"]
        r["lane"] = f"{r['worker']} · {i + 1}"
        r["start_s"] = (r["started_at"] - r["run_start"]).total_seconds()
        r["end_s"] = (r["ended_at"] - r["run_start"]).total_seconds()
        for k in ("started_at", "ended_at", "run_start"):
            r.pop(k)
    return j({"runs": runs, "run_id": run_id, "attempts": rows})
