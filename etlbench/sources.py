"""Sources defined by YAML (KNOWLEDGE.md section 2), and their partitions (section 3)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import yaml

IDENT = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
TYPES = re.compile(r"^(timestamp|smallint|integer|bigint|double precision|text|boolean|numeric\(\d+,\d+\))$")
FORMATS = ("parquet", "ndjson_gz")


class SourceError(ValueError):
    pass


@dataclass(frozen=True)
class Column:
    name: str
    src: str  # dotted path for nested JSON
    type: str


@dataclass(frozen=True)
class Derived:
    name: str
    sql: str
    type: str


@dataclass(frozen=True)
class Rule:
    reason: str
    when: str


@dataclass(frozen=True)
class Aggregate:
    table: str
    time_column: str
    create: str
    refresh: str


@dataclass(frozen=True)
class Dimension:
    table: str
    url: str
    columns: tuple[Column, ...]


@dataclass(frozen=True)
class Partition:
    source: str
    key: str  # 2023-03 (month) or 2025-09-08T14 (hour)
    start: datetime
    end: datetime

    @property
    def task_suffix(self) -> str:
        return self.key.lower().replace("-", "_").replace("t", "_t")


def _month_add(d: datetime, n: int) -> datetime:
    m = d.year * 12 + d.month - 1 + n
    return d.replace(year=m // 12, month=m % 12 + 1, day=1, hour=0, minute=0, second=0, microsecond=0)


@dataclass
class Source:
    name: str
    title: str
    partition: str  # month | hour
    url: str
    format: str
    table: str
    table_partition: str  # month | day
    time_column: str
    schedule: dict
    columns: tuple[Column, ...]
    derive: tuple[Derived, ...] = ()
    rules: tuple[Rule, ...] = ()
    dimensions: tuple[Dimension, ...] = ()
    aggregates: tuple[Aggregate, ...] = ()
    datasets: dict[str, dict] = field(default_factory=dict)

    # ---- partitions --------------------------------------------------------------------------

    def partition_at(self, when: datetime) -> Partition:
        """The partition containing a moment."""
        when = when.replace(tzinfo=None)
        if self.partition == "month":
            start = when.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            return Partition(self.name, start.strftime("%Y-%m"), start, _month_add(start, 1))
        start = when.replace(minute=0, second=0, microsecond=0)
        return Partition(self.name, start.strftime("%Y-%m-%dT%H"), start, start + timedelta(hours=1))

    def partition_of(self, key: str) -> Partition:
        fmt = "%Y-%m" if self.partition == "month" else "%Y-%m-%dT%H"
        try:
            p = self.partition_at(datetime.strptime(key, fmt))
        except ValueError:
            raise SourceError(f"{self.name}: bad partition key {key!r} (expected {fmt})") from None
        return p

    def dataset(self, name: str) -> list[Partition]:
        spec = self.datasets[name]
        first, last = self.partition_of(spec["from"]), self.partition_of(spec["to"])
        out, p = [], first
        while p.start <= last.start:
            out.append(p)
            if self.partition == "month":
                p = self.partition_at(_month_add(p.start, spec.get("step_months", 1)))
            else:
                p = self.partition_at(p.start + timedelta(hours=spec.get("step_hours", 1)))
        return out

    def scheduled_partition(self, logical_date: datetime) -> Partition:
        """The partition a scheduled run processes: its logical date minus the publication lag."""
        d = logical_date.replace(tzinfo=None)
        if self.partition == "month":
            return self.partition_at(_month_add(d, -int(self.schedule.get("lag_months", 0))))
        return self.partition_at(d - timedelta(hours=int(self.schedule.get("lag_hours", 0))))

    def url_for(self, p: Partition) -> str:
        s = p.start
        return self.url.format(yyyy=f"{s.year:04d}", mm=f"{s.month:02d}", dd=f"{s.day:02d}", h=str(s.hour))

    def file_name(self, p: Partition) -> str:
        return self.url_for(p).rsplit("/", 1)[-1]

    def table_partition_for(self, p: Partition) -> tuple[str, datetime, datetime]:
        """The warehouse table holding this partition's rows: (name, start, end)."""
        if self.table_partition == "month":
            start = p.start.replace(day=1, hour=0)
            return f"{self.table}_{start:%Y_%m}", start, _month_add(start, 1)
        start = p.start.replace(hour=0)
        return f"{self.table}_{start:%Y_%m_%d}", start, start + timedelta(days=1)

    @property
    def output_columns(self) -> list[str]:
        return [c.name for c in self.columns] + [d.name for d in self.derive]

    @property
    def column_types(self) -> dict[str, str]:
        return {c.name: c.type for c in self.columns} | {d.name: d.type for d in self.derive}


def _columns(spec: dict, where: str) -> tuple[Column, ...]:
    out = []
    for name, c in spec.items():
        if not IDENT.match(name) or not TYPES.match(c.get("type", "")):
            raise SourceError(f"{where}: bad column {name!r} or type {c.get('type')!r}")
        out.append(Column(name, str(c["from"]), c["type"]))
    return tuple(out)


def load_source(path: Path) -> Source:
    d = yaml.safe_load(path.read_text())
    where = path.name
    for key in ("name", "table", "time_column"):
        if not IDENT.match(str(d.get(key, ""))):
            raise SourceError(f"{where}: bad {key} {d.get(key)!r}")
    if d.get("partition") not in ("month", "hour") or d.get("table_partition") not in ("month", "day"):
        raise SourceError(f"{where}: partition must be month|hour and table_partition month|day")
    if d.get("format") not in FORMATS:
        raise SourceError(f"{where}: format must be one of {FORMATS}")
    derive = []
    for name, spec in (d.get("derive") or {}).items():
        if not IDENT.match(name) or not TYPES.match(spec.get("type", "")):
            raise SourceError(f"{where}: bad derived column {name!r}")
        derive.append(Derived(name, spec["sql"], spec["type"]))
    src = Source(
        name=d["name"], title=d.get("title", d["name"]), partition=d["partition"], url=d["url"], format=d["format"],
        table=d["table"], table_partition=d["table_partition"], time_column=d["time_column"],
        schedule=d.get("schedule") or {}, columns=_columns(d["columns"], where), derive=tuple(derive),
        rules=tuple(Rule(r["reason"], r["when"]) for r in d.get("rules") or []),
        dimensions=tuple(Dimension(x["table"], x["url"], _columns(x["columns"], where))
                         for x in d.get("dimensions") or []),
        aggregates=tuple(Aggregate(**a) for a in d.get("aggregates") or []),
        datasets=d.get("datasets") or {},
    )  # fmt: skip
    if src.time_column not in src.output_columns:
        raise SourceError(f"{where}: time_column {src.time_column!r} is not a column")
    for name in [x.table for x in src.dimensions] + [a.table for a in src.aggregates] + list(src.datasets):
        if not IDENT.match(name):
            raise SourceError(f"{where}: bad name {name!r}")
    return src


def load_sources(folder: Path) -> dict[str, Source]:
    sources = {}
    for path in sorted(Path(folder).glob("*.yaml")):
        s = load_source(path)
        if s.name in sources:
            raise SourceError(f"source {s.name!r} defined twice")
        sources[s.name] = s
    return sources
