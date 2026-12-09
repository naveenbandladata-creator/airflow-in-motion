"""Tests for our dags. Run with:  pytest tests/"""
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

DAGS = Path(__file__).parent.parent / "dags"


@pytest.fixture(scope="session")
def dagbag():
    return DagBag(dag_folder=str(DAGS))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_all_dags_loaded(dagbag):
    assert {"ipl_ingest", "ipl_load", "ipl_daily_results", "ipl_quality"} <= set(dagbag.dag_ids)


def test_every_dag_has_tags(dagbag):
    for dag_id, dag in dagbag.dags.items():
        assert dag.tags, f"{dag_id} has no tags"


def test_ipl_load_order(dagbag):
    dag = dagbag.dags["ipl_load"]
    assert "load_matches" in dag.get_task("create_table").downstream_task_ids
    assert "check_data" in dag.get_task("load_matches").downstream_task_ids
