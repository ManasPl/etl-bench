import os

import asyncpg
import pytest

from etlbench.config import ROOT

TEST_DB = os.environ.get("TEST_WAREHOUSE_URL", "postgresql://wh:wh@localhost:5439/wh_test")


@pytest.fixture
async def warehouse():
    """A fresh, empty test database per test (never the real warehouse)."""
    admin_url, name = TEST_DB.rsplit("/", 1)
    admin = await asyncpg.connect(f"{admin_url}/postgres")
    await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    await admin.execute(f'CREATE DATABASE "{name}"')
    await admin.close()
    yield TEST_DB


@pytest.fixture
def sources_dir():
    return ROOT / "sources"
