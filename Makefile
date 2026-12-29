.PHONY: setup generate ingest transform test bench all

PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
DBT    ?= $(if $(wildcard .venv/bin/dbt),.venv/bin/dbt,dbt)
PYTEST ?= $(if $(wildcard .venv/bin/pytest),.venv/bin/pytest,pytest)

DATA_DIR := $(abspath data)
DB_PATH  := $(abspath data/lakehouse.duckdb)
DATES    := 2026-01-01 2026-01-02 2026-01-03 2026-01-04 2026-01-05

setup:
	@if [ ! -d ".venv" ] && [ -z "$$CI" ]; then \
		python3 -m venv .venv; \
	fi
	@if [ -z "$$CI" ] && [ -x ".venv/bin/pip" ]; then \
		.venv/bin/pip install -q --upgrade pip && .venv/bin/pip install -q -r requirements.txt; \
	else \
		$(PYTHON) -m pip install -q -r requirements.txt; \
	fi

generate:
	$(PYTHON) src/generator.py --output-dir "$(DATA_DIR)/raw" --rows-per-partition 100000 --seed 42

ingest:
	@for d in $(DATES); do \
		echo "Ingesting partition $$d ..."; \
		$(PYTHON) src/ingest.py \
			--partition-date "$$d" \
			--raw-dir "$(DATA_DIR)/raw" \
			--staged-dir "$(DATA_DIR)/staged" \
			--quarantine-dir "$(DATA_DIR)/quarantine"; \
	done

transform:
	LAKEHOUSE_DATA_DIR="$(DATA_DIR)" LAKEHOUSE_DB_PATH="$(DB_PATH)" \
		$(DBT) run --project-dir dbt_project --profiles-dir dbt_project --select stg_events
	LAKEHOUSE_DATA_DIR="$(DATA_DIR)" LAKEHOUSE_DB_PATH="$(DB_PATH)" \
		$(DBT) test --project-dir dbt_project --profiles-dir dbt_project --select assert_null_rate_circuit_breaker
	LAKEHOUSE_DATA_DIR="$(DATA_DIR)" LAKEHOUSE_DB_PATH="$(DB_PATH)" \
		$(DBT) run --project-dir dbt_project --profiles-dir dbt_project --select fct_events

test:
	$(PYTEST) -v
	LAKEHOUSE_DATA_DIR="$(DATA_DIR)" LAKEHOUSE_DB_PATH="$(DB_PATH)" \
		$(DBT) test --project-dir dbt_project --profiles-dir dbt_project

bench:
	$(PYTHON) benchmarks/run_bench.py --raw-dir "$(DATA_DIR)/raw"

all:
	$(MAKE) setup
	$(MAKE) generate ingest transform test bench
