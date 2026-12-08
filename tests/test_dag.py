"""DAG structure checks. Needs Airflow, which lives in a separate venv
(`make airflow-setup`), so this module is skipped in the main test run."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS), include_examples=False)


def test_dag_imports_cleanly(dagbag):
    assert dagbag.import_errors == {}
    assert "tradelake_daily" in dagbag.dags


def test_task_order(dagbag):
    dag = dagbag.dags["tradelake_daily"]
    order = ["land_raw_files", "ingest", "quality_gate", "dbt_build", "report"]
    assert [t.task_id for t in dag.topological_sort()] == order
    for upstream, downstream in zip(order, order[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}


def test_scheduling_guards(dagbag):
    dag = dagbag.dags["tradelake_daily"]
    assert dag.max_active_runs == 1  # single DuckDB writer
    assert dag.catchup is False
    assert dag.get_task("quality_gate").retries == 0
    assert "dbt" in dag.get_task("dbt_build").bash_command
    assert " build " in dag.get_task("dbt_build").bash_command
