# Knowledge guide: etl-bench

Everything you need to explain this project in an interview, from first principles. Each section matches a part of the code.

---

## 1. What ETL is

**ETL** means extract, transform, load:

1. **Extract:** get data out of where it lives, such as files on a website, an API or another database.
2. **Transform:** clean it, reshape it and enrich it.
3. **Load:** put it in a **warehouse**, a database built for analysis, where dashboards and analysts query it.

**ELT** swaps the last two steps: load the raw data first, then transform it with SQL inside the warehouse. This project does both. Row-level cleaning happens in Python before loading, because there's no point storing a trip with a negative fare. The aggregates (trips per zone per hour) are built with SQL inside Postgres, from the rows already loaded.

**Batch or streaming?** This is **batch** ETL: data arrives as files covering a fixed period (a month or an hour), and each is processed as a unit. Streaming ETL processes each event as it happens. Batch is simpler, easier to retry and cheaper. It's the right choice when the data itself arrives in batches.

---

## 2. Sources as configuration

Each source is a YAML file:

| Key | Meaning | Taxi | GitHub |
| --- | --- | --- | --- |
| `url` | Download address with placeholders | `.../yellow_tripdata_{yyyy}-{mm}.parquet` | `.../{yyyy}-{mm}-{dd}-{h}.json.gz` |
| `partition` | How the data is split | month | hour |
| `format` | File format | Parquet | gzipped JSON lines |
| `columns` | Output name → source column (a dotted path for nested JSON) | `pickup_at: tpep_pickup_datetime` | `actor_login: actor.login` |
| `derive` | New columns, as SQL expressions | trip duration, speed | is the actor a bot? |
| `rules` | Reasons to reject a row, as SQL conditions | `fare_amount < 0` | `repo_name IS NULL` |
| `lookups` | Small tables to join | taxi zones (borough, zone name) | — |
| `aggregates` | SQL run in the warehouse after each load | trips per zone per hour | events per type per hour |

**A rejected row** gets the reason of the first rule it matches, and is counted under that reason. The counts are stored per partition, so you can see that January had 25,049 negative fares and how that changes month by month. The framework also rejects any row whose timestamp falls outside its partition, such as a January file holding a trip from 2008. That matters for the load (section 5).

**Data minimisation.** GitHub events include commit authors' names, email addresses and commit messages. None of it is needed for the dashboards, so it's never extracted. The warehouse keeps the event type, time, public username, repo name and a few counts.

---

## 3. Partitions and schedules

A **partition** is the unit of work: one month of taxi data, or one hour of GitHub data. Everything happens per partition: download, transform, load, retry and measurement. Partitions are independent, which is what lets them run in parallel.

**The logical date.** dag-scheduler gives every run a **logical date**: the period it's responsible for, not the moment it happens to run. A rerun of last Tuesday's run processes last Tuesday's data, whenever it runs.

- **GitHub hourly:** runs at 10 minutes past each hour and processes the previous hour. GitHub Archive publishes each hour about 5 minutes after it ends (measured: files appear at hh:05).
- **Taxi monthly:** runs monthly and processes the month from 2 months earlier, because NYC publishes with a delay. If the file isn't out yet, the task fails and retries with backoff until it is.
- **Backfill:** DAGs covering fixed ranges (all of 2023, the week of 8–14 Sept 2025) process history. They're also what the experiments run.

**What we learned from the data itself:** GitHub's public event feed shrank about 40× after September 2025. One hour in June 2025 had 161,428 events; one hour in December 2026 had 3,883, with no push or repo-creation events at all. The heavy experiments therefore use a week from September 2025. A "feed history" DAG ingests one sample hour per week from then until now, so the shrinkage shows up in the data.

---

## 4. Transform: columnar data in batches

**Columnar formats.** Parquet stores each column together, compressed, with types. Reading 5 columns out of 19 reads only those 5. A month of taxi trips is 48 MB as Parquet and 446 MB once loaded into memory.

**Polars** is a DataFrame library written in Rust. Operations run on whole columns at once (**vectorised**), so cleaning 3 million rows is a few column operations, not 3 million Python loop iterations.

**Batches bound memory.** Processing a whole month at once costs about 450 MB, plus temporary copies. At 12 months in parallel, that would be most of this machine's 16 GB. So the transform reads 500,000 rows at a time, cleans them and loads them before reading the next batch. Memory per task stays roughly constant, however big the partition.

**JSON is different.** GitHub's nested JSON has to be parsed line by line, which is real CPU work in Python: about 115,000 events per second per core, measured. This is the workload where parallelism matters most.

**One thread per task.** Polars normally uses every core for itself. Here it's limited to one thread per task (`POLARS_MAX_THREADS=1`), so all the parallelism comes from the scheduler running tasks side by side. Otherwise, "8 parallel tasks" would really mean 8 × 10 threads fighting over 10 cores, and the measurements would mean nothing.

---

## 5. Load: COPY, partitioned tables and idempotency

**`COPY` versus `INSERT`.** `INSERT` sends one statement per row, or per small batch, and each is parsed and planned. `COPY` streams rows in one continuous flow, and is typically 5–10× faster for bulk loads.

**Partitioned tables.** `taxi_trips` is split into one Postgres table per month, and `github_events` into one per day. They're queried as one table. Benefits:
- A query for March reads only March's table (**partition pruning**).
- A month can be replaced cheaply.

**Idempotent loads.** A task can run twice: a retry after a crash, or a manual rerun. Loading twice must not double the data. So each load replaces its partition's rows **in one transaction**:

```sql
BEGIN;
TRUNCATE taxi_trips_2023_03;             -- or DELETE ... WHERE created_at in this hour (GitHub)
COPY taxi_trips_2023_03 FROM STDIN;      -- streamed, batch by batch
-- rebuild this partition's aggregates
COMMIT;
```

- If the process dies anywhere before `COMMIT`, Postgres rolls everything back, and the old data is still there, untouched.
- If it commits, the partition holds exactly one copy.
- Running it again gives the same result.

That's why the transform rejects rows from outside the partition. The load writes straight into March's own table, and Postgres refuses a row that doesn't belong there: one stray trip from 2008 would fail the entire March load. Every partition must contain only its own rows.

**Two retries at once.** When a worker is killed, dag-scheduler gives the task to another worker, but the killed worker's task process can keep running as an orphan. Two attempts may then load the same partition at the same time.
- For taxi months, `TRUNCATE` takes an exclusive lock on the month's table, so the two transactions would run one after the other anyway.
- For GitHub hours it would **not** be safe on its own, and a test proved it. An hour shares its day's table with 23 other hours, so the load uses `DELETE ... WHERE` that hour instead of `TRUNCATE`. `DELETE` only locks rows that already exist. Two attempts each delete the old rows, each insert their own copy, and the hour ends up with every event twice (the hourly summary table refused it with a duplicate-key error, which is how the test noticed).
- So every load first takes a **per-partition advisory lock** (`pg_advisory_xact_lock` on "source:partition"), held until COMMIT. The second attempt waits, then deletes what the first one committed and loads the same rows again.
- Both attempts read the same file, so whichever commits last leaves the same result.

`tests/test_load.py` runs four loads of one hour at the same time and checks there is exactly one copy. The kill test (section 8) checks it with real SIGKILLs.

---

## 6. Concurrency: where it stops scaling

**Processes, not threads.** Python's GIL lets only one thread run Python code at a time. CPU-heavy work like JSON parsing therefore can't speed up with threads. dag-scheduler runs every task as its own process, so tasks really do run on separate cores.

**Speed-up and efficiency:**
- **Speed-up** at *N* workers = time with 1 worker ÷ time with *N*.
- **Efficiency** = speed-up ÷ *N*. 100% means perfectly linear; 50% means half of each added worker is wasted.

**Amdahl's law.** If a fraction *s* of the work can't run in parallel, the best possible speed-up is 1 / (s + (1 − s)/N). With *s* = 10%, even infinite workers give at most 10×. Serial parts here include scheduling, dependency resolution, the final publish step, and anything that serialises in the database.

**Why it stops on this machine.** The data will show which of these limits come first:
- **Cores:** 10 in total, but only 4 are performance cores. The other 6 are efficiency cores, which are slower. Going from 4 to 8 workers adds slower cores.
- **Memory bandwidth and memory:** many tasks streaming data at once compete for the same memory bus.
- **The warehouse:** every load writes to Postgres's write-ahead log, which is one sequential stream. `COPY`s from many tasks queue up behind it. Disk syncs at commit add to that.
- **Uneven work (stragglers):** with 12 monthly partitions and 8 workers, the last 4 months run while 4 workers sit idle. Total time is set by the slowest partition, not the average.
- **Overhead:** each task starts a Python process and imports Polars, which costs fractions of a second that never shrink.

---

## 7. Measuring honestly

- **Wall time:** from triggering the run to the run finishing, as dag-scheduler records it.
- **Per-stage time:** each task records its extract, transform and load seconds. This shows whether a slowdown comes from CPU (transform) or from the database (load).
- **Throughput:** rows loaded per second; for raw input, MB per second.
- **System samples, every second:** CPU % of each core, memory, disk bytes read and written, and the number of task processes running. psutil reads these from the OS.
- **Cache:** experiments process files already downloaded, so network speed doesn't pollute the result. Download time is measured separately, once.
- **Repeats:** each concurrency level runs on the same data with the same code. The warehouse partitions are replaced each time, so every run does the same amount of work.

---

## 8. Failures: proving nothing is lost or duplicated

The kill test runs the full taxi year at 8 workers, and while it runs it repeatedly sends `SIGKILL` (no cleanup at all) to:
- **worker processes:** their leased tasks are reclaimed and retried elsewhere;
- **task processes in the middle of a load:** their transaction rolls back and the task is retried.

Afterwards, for every month, the row count and the totals (trips, fares and tips) must equal those of a clean run, to the cent. A partition loaded twice, or half-loaded, would show up as a mismatch.

---

## 9. Glossary

| Term | Meaning |
| --- | --- |
| ETL / ELT | Extract, transform, load; or load first and transform inside the warehouse |
| Warehouse | A database organised for analysis queries |
| Partition | A unit of data and work: one month or one hour |
| Logical date | The period a run is responsible for, not when it runs |
| Backfill | Processing past periods |
| Idempotent | Doing it twice gives the same result as doing it once |
| Columnar / Parquet | Storing each column together, compressed and typed |
| Vectorised | Operating on a whole column at once instead of row by row |
| `COPY` | Postgres's bulk-load command |
| Partition pruning | Reading only the table partitions a query needs |
| Speed-up / efficiency | Time(1) ÷ Time(N); speed-up ÷ N |
| Amdahl's law | The serial fraction caps the possible speed-up |
| Straggler | The slowest task, which decides when a parallel stage ends |
| Data minimisation | Collecting only the personal data you need |

---

## 10. Interview questions to practise

1. What's the difference between ETL and ELT? Which parts of this project are which?
2. What is a logical date, and why not just use "now"?
3. How do you make a load idempotent? What happens if the process dies halfway?
4. Two attempts of the same task load the same partition at the same time. What happens?
5. Why process data in batches? What decides the batch size?
6. Why limit Polars to one thread per task here?
7. Why processes instead of threads in Python?
8. You add workers and it stops getting faster. List what could be limiting it, and how you'd tell which one it is.
9. State Amdahl's law. What's the serial part of this pipeline?
10. Why is `COPY` faster than `INSERT`?
11. How would you prove that killing workers mid-run lost or duplicated nothing?
12. The source's data volume dropped 40× overnight. How would your pipeline notice?
