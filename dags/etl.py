"""Every etl-bench DAG, generated from sources/*.yaml (see etlbench/dagdefs.py)."""

from etlbench.config import Settings
from etlbench.dagdefs import build
from etlbench.sources import load_sources

globals().update(build(load_sources(Settings().sources_dir)))
