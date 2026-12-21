import pytest
from airflow.dag_processing.dagbag import DagBag

bag = DagBag(dag_folder="/opt/airflow/dags")


def test_every_dag_file_loads():
    assert bag.import_errors == {}


def test_check_stops_an_empty_match():
    check = bag.get_dag("ipl_report").get_task("check_data").python_callable
    with pytest.raises(ValueError):
        check({"date": "2026-05-31", "runs": {}})
