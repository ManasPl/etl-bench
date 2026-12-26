"""Warehouse setup and the idempotent partition load (KNOWLEDGE.md section 5)."""

from __future__ import annotations

import io
from datetime import datetime
from pathlib import Path

import asyncpg
import polars as pl

from etlbench.config import ROOT
from etlbench.extract import fetch
from etlbench.sources import Source

SETUP_LOCK = 737001
DDL_LOCK = 737002


def _lit(d: datetime) -> str:
    """A timestamp literal for DDL (partition bounds can't be query parameters). Only ever
    built from datetimes we computed, never from input text."""
    return f"'{d:%Y-%m-%d %H:%M:%S}'"


async def setup(conn: asyncpg.Connection, sources: dict[str, Source], settings) -> None:
    """Create everything once; safe to call from every task (an advisory lock serialises it)."""
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1)", SETUP_LOCK)
        await conn.execute((ROOT / "migrations" / "001_warehouse.sql").read_text())
        for s in sources.values():
            cols = ", ".join(f"{name} {typ}" for name, typ in s.column_types.items())
            await conn.execute(f"CREATE TABLE IF NOT EXISTS {s.table} ({cols}) PARTITION BY RANGE ({s.time_column})")
            for a in s.aggregates:
                await conn.execute(a.create)
            for d in s.dimensions:
                cols = ", ".join(f"{c.name} {c.type}" for c in d.columns)
                await conn.execute(f"CREATE TABLE IF NOT EXISTS {d.table} ({cols})")
                if not await conn.fetchval(f"SELECT EXISTS (SELECT 1 FROM {d.table})"):
                    await load_dimension(conn, d, settings)


async def load_dimension(conn, d, settings) -> None:
    path = fetch(d.url, Path(settings.cache_dir) / "dimensions" / d.url.rsplit("/", 1)[-1], settings.user_agent).path
    df = pl.read_csv(path, infer_schema_length=0).select([pl.col(c.src).alias(c.name) for c in d.columns])
    await conn.copy_to_table(d.table, source=io.BytesIO(df.write_csv().encode()), columns=df.columns, format="csv",
                             header=True)  # fmt: skip


async def ensure_table_partition(conn, s: Source, name: str, start: datetime, end: datetime) -> None:
    """Create the warehouse table partition if missing. Several tasks may need the same day's
    table at once, so creation is serialised by an advisory lock."""
    exists = await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", name)
    if exists:
        return
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1)", DDL_LOCK)
        await conn.execute(
            f"CREATE TABLE IF NOT EXISTS {name} PARTITION OF {s.table} FOR VALUES FROM ({_lit(start)}) TO ({_lit(end)})"
        )


def to_csv(df: pl.DataFrame) -> bytes:
    return df.write_csv(include_header=False, datetime_format="%Y-%m-%d %H:%M:%S%.f").encode()
