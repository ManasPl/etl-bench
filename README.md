# etl-bench

Real public data through a real ETL pipeline, scheduled and run by [dag-scheduler](https://github.com/ManasPl/dag-scheduler), and measured: how fast it goes, how that changes with more parallel workers and more data, and whether it survives workers being killed mid-run.

> **Status:** pipeline, experiments, dashboard and tests built; full-scale results being recorded. The learning notes for every concept are in [KNOWLEDGE.md](KNOWLEDGE.md).

## The data

| Source | What | Split into | Volume used |
| --- | --- | --- | --- |
| NYC taxi trips | Every yellow-cab trip, from NYC's Taxi & Limousine Commission (Parquet) | Months | All of 2023: 12 files, ~600 MB, ~38 million trips |
| GitHub Archive | Every public GitHub event (gzipped JSON, one file per hour) | Hours | The week of 8–14 Sept 2025: 168 files, ~15 GB, ~25 million events. Plus one sample hour per week since then, and live hourly data |

Both are dirty in real ways. In January 2023 alone, 25,049 trips have a negative fare, 45,862 a zero distance, and 41,763 an unknown pickup zone. Every rejected row is counted by reason.

**A source is a config file** (`sources/*.yaml`): where to download it, how it's split, which columns to keep, derived columns and cleaning rules (as SQL expressions), and the aggregate tables to build. Adding a dataset means adding a file.

## What it shows

- **Scheduled, incremental ingestion:**
  - Taxi data arrives monthly.
  - GitHub data arrives hourly, about 5 minutes after each hour ends.
  - Each scheduled run takes in only its own month or hour, and the warehouse keeps growing.
- **Extract → transform → load per partition:**
  - Downloads are cached.
  - The transform cleans and enriches the data with Polars, in batches so memory stays bounded.
  - The load uses Postgres `COPY` and replaces that partition's rows in one transaction. A retry never duplicates data.
- **Concurrency sweep:** the same data processed with 1, 2, 4, 8, 16 and 32 parallel tasks, showing where scaling stops on a 10-core machine and why.
- **Data-size sweep:** 1 → 12 months of taxi data and 1 hour → 1 week of GitHub data, timed at the best concurrency.
- **Kill test:** workers and task processes are killed mid-load. The warehouse must end up exactly equal to a clean run: the same rows and the same totals.
- **Live dashboard:**
  - Rows per second, CPU for each core, memory, and a timeline of every task.
  - Charts of every experiment's results.

## Run it

```bash
docker compose up -d                      # scheduler DB on :5440, warehouse on :5439
python3.12 -m venv .venv && .venv/bin/pip install -e ".[dev]"

.venv/bin/uvicorn etlbench.dashboard:app --port 8004 &   # dashboard: http://localhost:8004
.venv/bin/python -m etlbench.sampler &                   # 1-second CPU / memory / rows samples

# Download first, so timings measure processing and not the network
.venv/bin/python -m etlbench.experiment download taxi_2023_12m
.venv/bin/python -m etlbench.experiment download github_2025w37_1w --parallel 8

# Experiments: each restarts dag-scheduler with the right workers × slots and runs the dataset's DAG
.venv/bin/python -m etlbench.experiment concurrency taxi_2023_12m
.venv/bin/python -m etlbench.experiment size taxi_2023_01m taxi_2023_03m taxi_2023_06m taxi_2023_12m --concurrency 8
.venv/bin/python -m etlbench.experiment chaos taxi_2023_12m --concurrency 8 --kill-every 5

# Or run dag-scheduler yourself (UI on http://localhost:8002) and trigger DAGs from its UI
./run-cluster.sh 2 4
```

`run-cluster.sh` always points dag-scheduler at this project's own scheduler database and `dags/` folder.

| Where | What |
| --- | --- |
| `sources/*.yaml` | The datasets: URL, partitioning, columns, derived columns, rules, aggregates, named datasets |
| `etlbench/sources.py` | Loads and validates a config; partitions and their warehouse tables |
| `etlbench/extract.py` | Cached download (temp file, size check, then rename) |
| `etlbench/transform.py` | Batched read of Parquet or gzipped JSON, derived columns, rules → rejects by reason |
| `etlbench/pipeline.py` | One partition: lock, empty, COPY batches, rebuild aggregates, COMMIT |
| `etlbench/dagdefs.py`, `dags/etl.py` | dag-scheduler DAGs generated from the configs |
| `etlbench/experiment.py` | Download, concurrency, data-size and kill experiments |
| `etlbench/sampler.py`, `etlbench/dashboard.py` | Measurements and the dashboard |

## Stack

Python 3.12, Polars, PostgreSQL 16 (asyncpg, `COPY`), dag-scheduler, FastAPI, Chart.js, psutil, Docker Compose, pytest, GitHub Actions.
