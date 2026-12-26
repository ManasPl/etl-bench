# etl-bench

Real public data through a real ETL pipeline, scheduled and run by [dag-scheduler](https://github.com/ManasPl/dag-scheduler), and measured: how fast it goes, how that changes with more parallel workers and more data, and whether it survives workers being killed mid-run.

> **Status:** design written; code in progress. The learning notes for every concept are in [KNOWLEDGE.md](KNOWLEDGE.md).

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

## Stack

Python 3.12, Polars, PostgreSQL 16 (asyncpg, `COPY`), dag-scheduler, FastAPI, Chart.js, psutil, Docker Compose, pytest, GitHub Actions.
