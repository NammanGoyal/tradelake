# tradelake: run `make help` for targets.
PYTHON      ?= .venv/bin/python
DBT         ?= .venv/bin/dbt
AIRFLOW_VENV ?= .venv-airflow
RAW         ?= data/raw
DB          ?= warehouse/tradelake.duckdb
DBT_FLAGS   = --project-dir transform --profiles-dir transform
export TRADELAKE_DB_PATH := $(abspath $(DB))

.PHONY: help setup data ingest dq dbt-build report pipeline test pytest dag-test airflow-setup clean

help:
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

setup: ## create .venv and install pinned dependencies
	python3 -m venv .venv
	.venv/bin/pip install -r requirements.txt

data: ## generate the seeded synthetic dataset into data/raw
	$(PYTHON) -m tradelake generate --out $(RAW)

ingest: ## load raw CSV/Parquet into DuckDB (idempotent)
	$(PYTHON) -m tradelake ingest --raw $(RAW) --db $(DB)

dq: ## run the raw data quality gate (fails on error-level checks)
	$(PYTHON) -m tradelake dq --db $(DB)

dbt-build: ## dbt seed + run + test (incl. unit tests) against DuckDB
	$(DBT) build $(DBT_FLAGS)

report: ## write reports/index.html from the marts
	$(PYTHON) -m tradelake report --db $(DB) --out reports/index.html

pipeline: data ingest dq dbt-build report ## the full pipeline, same order as the Airflow DAG

pytest: ## python unit + integration tests
	$(PYTHON) -m pytest

test: pytest pipeline ## pytest, then the full pipeline including `dbt build`

airflow-setup: ## separate venv for Airflow (pinned with the official constraints file)
	python3 -m venv $(AIRFLOW_VENV)
	$(AIRFLOW_VENV)/bin/pip install -r requirements-airflow.txt \
	  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.1.3/constraints-3.13.txt

AIRFLOW_ENV = AIRFLOW_HOME=$(abspath .airflow) AIRFLOW__CORE__DAGS_FOLDER=$(abspath dags) \
	AIRFLOW__CORE__LOAD_EXAMPLES=False TRADELAKE_PYTHON=$(abspath $(PYTHON)) \
	TRADELAKE_DBT=$(abspath $(DBT))

dag-test: ## import-check the DAG and run it once with `airflow dags test`
	$(AIRFLOW_ENV) $(AIRFLOW_VENV)/bin/python -m pytest tests/test_dag.py
	$(AIRFLOW_ENV) $(AIRFLOW_VENV)/bin/airflow db migrate >/dev/null
	$(AIRFLOW_ENV) $(AIRFLOW_VENV)/bin/airflow dags test tradelake_daily

clean: ## delete generated data, warehouse, report and dbt artifacts
	rm -rf data warehouse reports transform/target transform/logs .airflow
