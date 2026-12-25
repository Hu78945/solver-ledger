import os
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]

# Set before solver_ledger.definitions is imported: Dagster partitions are built from the block range at import time.
os.environ.update(
    SOLVER_LEDGER_OFFLINE="1",
    SOLVER_LEDGER_CACHE=str(ROOT / "fixtures"),
    SOLVER_LEDGER_BLOCKS=(ROOT / "fixtures" / "range.txt").read_text().strip(),
    SOLVER_LEDGER_DB="ledger_test",
)


@pytest.fixture(scope="session")
def loaded():
    """The recorded fixture, ingested through Dagster and built with dbt in a throwaway database."""
    from solver_ledger import warehouse
    from solver_ledger.definitions import run_all

    ch = warehouse.client()  # no skip when ClickHouse is down: a green run must mean these tests ran
    for db in (warehouse.db(), warehouse.raw_db()):
        ch.command(f"DROP DATABASE IF EXISTS {db}")
    run_all()
    yield ch
    for db in (warehouse.db(), warehouse.raw_db()):
        ch.command(f"DROP DATABASE IF EXISTS {db}")
