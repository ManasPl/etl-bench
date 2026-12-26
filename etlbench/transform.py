"""Transform: read a partition in batches, derive columns, apply the cleaning rules
(KNOWLEDGE.md sections 2 and 4)."""

from __future__ import annotations

import os

# One thread per task: all parallelism comes from the scheduler running tasks side by side
# (section 4). Must be set before Polars is imported.
os.environ.setdefault("POLARS_MAX_THREADS", "1")

import gzip  # noqa: E402
from collections import Counter  # noqa: E402
from collections.abc import Iterator  # noqa: E402
from pathlib import Path  # noqa: E402

import orjson  # noqa: E402
import polars as pl  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from etlbench.sources import Partition, Source  # noqa: E402

POLARS_TYPES = {
    "smallint": pl.Int16, "integer": pl.Int32, "bigint": pl.Int64, "double precision": pl.Float64,
    "text": pl.Utf8, "boolean": pl.Boolean, "timestamp": pl.Datetime("us"),
}  # fmt: skip
OUTSIDE = "time outside its partition"
INVALID_JSON = "invalid JSON"


def polars_type(sql_type: str):
    return pl.Float64 if sql_type.startswith("numeric") else POLARS_TYPES[sql_type]


def _cast(col: pl.Expr, sql_type: str, from_text: bool) -> pl.Expr:
    if sql_type == "timestamp" and from_text:  # GitHub: 2025-09-08T14:00:01Z
        return col.str.to_datetime("%Y-%m-%dT%H:%M:%SZ", strict=False, time_unit="us")
    return col.cast(polars_type(sql_type), strict=False)  # unparseable → null, then the rules decide


def read_batches(src: Source, path: Path, batch_rows: int, bad: Counter) -> Iterator[pl.DataFrame]:
    """Typed batches with the output column names. Memory stays bounded by batch_rows."""
    if src.format == "parquet":
        f = pq.ParquetFile(path)
        for rb in f.iter_batches(batch_size=batch_rows, columns=[c.src for c in src.columns]):
            df = pl.from_arrow(rb)
            yield df.select([_cast(pl.col(c.src), c.type, False).alias(c.name) for c in src.columns])
        return
    # ndjson_gz: parse line by line, pulling out only the configured fields.
    paths = [(c.name, c.src.split(".")) for c in src.columns]
    cols: dict[str, list] = {name: [] for name, _ in paths}
    n = 0

    def flush() -> pl.DataFrame:
        raw = pl.DataFrame({name: pl.Series(name, vals, strict=False) for name, vals in cols.items()})
        out = raw.select([
            _cast(pl.col(c.name).cast(pl.Utf8, strict=False), c.type, True).alias(c.name)
            if c.type == "timestamp" else _cast(pl.col(c.name), c.type, False).alias(c.name)
            for c in src.columns
        ])  # fmt: skip
        for v in cols.values():
            v.clear()
        return out

    with gzip.open(path, "rb") as fh:
        for line in fh:
            try:
                obj = orjson.loads(line)
            except orjson.JSONDecodeError:
                bad[INVALID_JSON] += 1
                continue
            for name, parts in paths:
                v = obj
                for p in parts:
                    v = v.get(p) if isinstance(v, dict) else None
                    if v is None:
                        break
                cols[name].append(v if not isinstance(v, dict | list) else None)
            n += 1
            if n % batch_rows == 0:
                yield flush()
    if any(cols.values()):
        yield flush()


class Cleaner:
    """Compiled once per task: derived-column and rule expressions."""

    def __init__(self, src: Source, part: Partition):
        self.src = src
        self.derive = [pl.sql_expr(d.sql).cast(polars_type(d.type), strict=False).alias(d.name) for d in src.derive]
        t = pl.col(src.time_column)
        reason = pl.when(t.is_null() | (t < part.start) | (t >= part.end)).then(pl.lit(OUTSIDE))
        for r in src.rules:
            reason = reason.when(pl.sql_expr(r.when)).then(pl.lit(r.reason))
        self.reason = reason.otherwise(pl.lit(None, dtype=pl.Utf8)).alias("_reason")
        self.output = src.output_columns

    def clean(self, df: pl.DataFrame, rejects: Counter) -> pl.DataFrame:
        df = df.with_columns(self.derive).with_columns(self.reason)
        for reason, count in df.group_by("_reason").len().iter_rows():
            if reason is not None:
                rejects[reason] += count
        return df.filter(pl.col("_reason").is_null()).select(self.output)
