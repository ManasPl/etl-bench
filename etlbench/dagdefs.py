"""dag-scheduler DAGs built from the source configs (KNOWLEDGE.md section 3).

For each source:
  <source>_scheduled   runs on the source's cron; processes the partition its logical date
                       points at (minus the publication lag): extract → load.
  <dataset>            one per dataset in the config, run on demand (backfills, experiments):
                       extract_<p> → load_<p> for every partition, then verify.
"""

from __future__ import annotations

from datetime import datetime

from dagsched.dag import DAG, Task

from etlbench.config import Settings
from etlbench.sources import Source, load_sources

TASK_ENV = {"POLARS_MAX_THREADS": "1"}  # one thread per task: parallelism comes from the scheduler


def _logical(ctx) -> datetime:
    return datetime.fromisoformat(ctx.logical_date)


def _extract(source: str, key: str | None):
    def fn(ctx):
        from etlbench.pipeline import extract_partition

        s = load_sources(Settings().sources_dir)[source]
        k = key or s.scheduled_partition(_logical(ctx)).key
        f = extract_partition(source, k)
        print(f"{source} {k}: {'cached' if f.cached else f'downloaded in {f.seconds:.1f}s'}, {f.bytes:,} bytes")

    return fn


def _load(source: str, key: str | None):
    def fn(ctx):
        from etlbench.pipeline import RunInfo, run_load

        s = load_sources(Settings().sources_dir)[source]
        k = key or s.scheduled_partition(_logical(ctx)).key
        r = run_load(source, k, RunInfo(ctx.dag, ctx.run_id, ctx.try_number))
        print(f"{source} {k}: loaded {r.rows_loaded:,} of {r.rows_read:,} rows; rejected {dict(r.rejects)}")

    return fn


def _verify(source: str, dataset: str):
    def fn(ctx):
        from etlbench.verify import verify_run

        print(verify_run(source, dataset, ctx.run_id))

    return fn


def build(sources: dict[str, Source]) -> dict[str, DAG]:
    dags: dict[str, DAG] = {}
    for src in sources.values():
        if src.schedule.get("cron"):
            d = DAG(
                f"{src.name}_scheduled", schedule=src.schedule["cron"], description=f"{src.title}: newest partition"
            )
            d._add(Task("extract", fn=_extract(src.name, None), retries=8, retry_delay=600, max_retry_delay=6 * 3600,
                        timeout=900, env=TASK_ENV))  # fmt: skip
            d._add(Task("load", upstream=["extract"], fn=_load(src.name, None), retries=3, retry_delay=10,
                        timeout=3600, env=TASK_ENV))  # fmt: skip
            dags[d.name] = d
        for name in src.datasets:
            parts = src.dataset(name)
            d = DAG(name, description=f"{src.title}: {len(parts)} partitions, {parts[0].key} to {parts[-1].key}")
            for p in parts:
                d._add(Task(f"extract_{p.task_suffix}", fn=_extract(src.name, p.key), retries=4, retry_delay=10,
                            timeout=900, env=TASK_ENV))  # fmt: skip
                d._add(Task(f"load_{p.task_suffix}", upstream=[f"extract_{p.task_suffix}"],
                            fn=_load(src.name, p.key), retries=3, retry_delay=5, timeout=3600,
                            env=TASK_ENV))  # fmt: skip
            d._add(Task("verify", upstream=[f"load_{p.task_suffix}" for p in parts], fn=_verify(src.name, name),
                        retries=1, timeout=600, env=TASK_ENV))  # fmt: skip
            dags[d.name] = d
    return dags
