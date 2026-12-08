"""Airflow DAG: land raw files -> ingest -> quality gate -> dbt build -> report.

Every task shells out to the project's own virtualenv (TRADELAKE_PYTHON /
TRADELAKE_DBT). Airflow and dbt pin conflicting libraries, so they live in separate
environments; the DAG only orchestrates, it never imports pipeline code. That also
means a task runs exactly the same command a developer runs with ``make``.
"""

from __future__ import annotations

import os
import shlex
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_ROOT = Path(os.environ.get("TRADELAKE_HOME", Path(__file__).resolve().parents[1]))
PYTHON = os.environ.get("TRADELAKE_PYTHON", str(PROJECT_ROOT / ".venv/bin/python"))
DBT = os.environ.get("TRADELAKE_DBT", str(PROJECT_ROOT / ".venv/bin/dbt"))
RAW = PROJECT_ROOT / "data/raw"
DB = PROJECT_ROOT / "warehouse/tradelake.duckdb"
DBT_DIR = PROJECT_ROOT / "transform"

q = shlex.quote

with DAG(
    dag_id="tradelake_daily",
    description="Synthetic market data to DuckDB marts with dbt",
    schedule="0 22 * * 1-5",  # after the US close, weekdays
    start_date=datetime(2026, 7, 1),
    catchup=False,
    max_active_runs=1,  # DuckDB allows a single writer process
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["tradelake", "dbt", "duckdb"],
) as dag:
    common = {
        "cwd": str(PROJECT_ROOT),
        "env": {"TRADELAKE_DB_PATH": str(DB)},
        "append_env": True,
    }

    land_raw_files = BashOperator(
        task_id="land_raw_files",
        doc_md="Stands in for an upstream vendor drop: writes the seeded dataset. "
        "Deterministic, so re-runs produce identical files.",
        bash_command=f"{q(PYTHON)} -m tradelake generate --out {q(str(RAW))}",
        **common,
    )
    ingest = BashOperator(
        task_id="ingest",
        doc_md="Load new or changed files into raw.*; unchanged files are skipped by hash.",
        bash_command=f"{q(PYTHON)} -m tradelake ingest --raw {q(str(RAW))} --db {q(str(DB))}",
        **common,
    )
    quality_gate = BashOperator(
        task_id="quality_gate",
        doc_md="Fails the run (exit 1) on any error-level raw data check.",
        bash_command=f"{q(PYTHON)} -m tradelake dq --db {q(str(DB))}",
        retries=0,  # bad data will not fix itself on retry
        **common,
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        doc_md="Seeds, models and dbt tests in dependency order.",
        bash_command=(
            f"{q(DBT)} build --project-dir {q(str(DBT_DIR))} --profiles-dir {q(str(DBT_DIR))}"
        ),
        **common,
    )
    report = BashOperator(
        task_id="report",
        bash_command=(
            f"{q(PYTHON)} -m tradelake report --db {q(str(DB))} "
            f"--out {q(str(PROJECT_ROOT / 'reports/index.html'))}"
        ),
        **common,
    )

    land_raw_files >> ingest >> quality_gate >> dbt_build >> report
