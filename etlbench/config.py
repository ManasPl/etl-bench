import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    warehouse_url: str = field(default_factory=lambda: _env("WAREHOUSE_URL", "postgresql://wh:wh@localhost:5439/wh"))
    # dag-scheduler reads DATABASE_URL; etl-bench uses the same variable so both agree.
    scheduler_url: str = field(
        default_factory=lambda: _env("DATABASE_URL", "postgresql://sched:sched@localhost:5440/sched")
    )
    sources_dir: Path = field(default_factory=lambda: Path(_env("ETLBENCH_SOURCES", str(ROOT / "sources"))))
    cache_dir: Path = field(default_factory=lambda: Path(_env("ETLBENCH_CACHE", str(ROOT / "data" / "cache"))))
    batch_rows: int = field(default_factory=lambda: int(_env("ETLBENCH_BATCH_ROWS", "500000")))
    user_agent: str = "etl-bench/0.1 (educational ETL benchmark)"
