-- etl-bench's own tables in the warehouse. Fact, dimension and aggregate tables are created
-- from the source configs (etlbench/warehouse.py).

-- One row per partition load attempt that committed (KNOWLEDGE.md section 7).
CREATE TABLE IF NOT EXISTS load_runs (
    id             BIGSERIAL PRIMARY KEY,
    source         TEXT NOT NULL,
    partition_key  TEXT NOT NULL,
    dag            TEXT,
    run_id         BIGINT,                 -- dag-scheduler's dag_runs.id
    try_number     INT,
    pid            INT,
    file_bytes     BIGINT,
    rows_read      BIGINT NOT NULL,
    rows_loaded    BIGINT NOT NULL,
    rejects        JSONB NOT NULL,          -- {"negative fare": 25049, ...}
    read_s         DOUBLE PRECISION NOT NULL,   -- reading and parsing the file
    clean_s        DOUBLE PRECISION NOT NULL,   -- derived columns and rules
    copy_s         DOUBLE PRECISION NOT NULL,   -- COPY into Postgres
    aggregate_s    DOUBLE PRECISION NOT NULL,   -- rebuilding this partition's aggregates
    commit_s       DOUBLE PRECISION NOT NULL,
    started_at     TIMESTAMPTZ NOT NULL,
    finished_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_load_runs_run ON load_runs(run_id);
CREATE INDEX IF NOT EXISTS idx_load_runs_partition ON load_runs(source, partition_key, finished_at DESC);

-- Rows processed so far by each running attempt, updated after every batch: live rows/s.
CREATE TABLE IF NOT EXISTS task_progress (
    source         TEXT NOT NULL,
    partition_key  TEXT NOT NULL,
    run_id         BIGINT NOT NULL,
    try_number     INT NOT NULL,
    rows_done      BIGINT NOT NULL DEFAULT 0,
    state          TEXT NOT NULL DEFAULT 'running',   -- running | committed
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source, partition_key, run_id, try_number)
);

-- One row per second from the sampler (section 7).
CREATE TABLE IF NOT EXISTS metrics_samples (
    ts             TIMESTAMPTZ PRIMARY KEY,
    cpu            REAL[] NOT NULL,         -- % busy per core
    mem_used       BIGINT NOT NULL,
    mem_total      BIGINT NOT NULL,
    swap_used      BIGINT NOT NULL,
    disk_read      BIGINT NOT NULL,         -- bytes since the previous sample
    disk_write     BIGINT NOT NULL,
    task_procs     INT NOT NULL,            -- dag-scheduler task processes running
    rows_done      BIGINT NOT NULL          -- total of task_progress.rows_done
);

CREATE TABLE IF NOT EXISTS experiments (
    id             BIGSERIAL PRIMARY KEY,
    kind           TEXT NOT NULL CHECK (kind IN ('concurrency', 'size', 'chaos', 'download')),
    label          TEXT NOT NULL,           -- groups the runs of one sweep
    dataset        TEXT NOT NULL,
    concurrency    INT,
    workers        INT,
    slots          INT,
    run_id         BIGINT,
    state          TEXT NOT NULL,           -- success | failed
    started_at     TIMESTAMPTZ NOT NULL,
    ended_at       TIMESTAMPTZ NOT NULL,
    wall_s         DOUBLE PRECISION NOT NULL,
    partitions     INT,
    rows_read      BIGINT,
    rows_loaded    BIGINT,
    file_bytes     BIGINT,
    details        JSONB NOT NULL DEFAULT '{}'
);
