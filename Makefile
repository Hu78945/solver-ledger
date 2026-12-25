UV ?= uv
OFFLINE := SOLVER_LEDGER_OFFLINE=1 SOLVER_LEDGER_CACHE=fixtures SOLVER_LEDGER_BLOCKS=$(shell cat fixtures/range.txt 2>/dev/null)

.PHONY: install up down lint test run-fixture faults-fixture run faults dagster clean

install:  ## .venv from the lockfile, Python 3.12
	$(UV) sync --all-groups --locked

up:  ## ClickHouse on 127.0.0.1:18123
	docker compose up -d --wait

down:
	docker compose down

lint:
	$(UV) run ruff check .
	$(UV) run ruff format --check .

test: lint  ## unit tests, plus integration tests against ClickHouse on the recorded fixture (offline)
	$(UV) run pytest

run-fixture:  ## Dagster ingest + dbt build on the recorded fixture (offline)
	$(OFFLINE) $(UV) run solver-ledger run

faults-fixture:  ## fault benchmark on the fixture (offline; needs run-fixture) -> reports/faults-fixture.json
	$(OFFLINE) $(UV) run solver-ledger faults --seeds 2 --out reports/faults-fixture.json

run:  ## the same on the full three-hour range. The first run fetches from the public API and RPC into .cache
	$(UV) run solver-ledger run

faults:  ## fault benchmark on whatever `run` loaded -> reports/faults.json
	$(UV) run solver-ledger faults

dagster:  ## Dagster UI on http://127.0.0.1:13000
	$(UV) run dagster dev -m solver_ledger.definitions -p 13000

clean:
	rm -rf dbt/target dbt/logs logs .pytest_cache .ruff_cache
