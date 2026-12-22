import pytest
from airflow.dag_processing.dagbag import DagBag

bag = DagBag(dag_folder="/opt/airflow/dags")


def test_every_dag_file_loads():
    assert bag.import_errors == {}


def test_check_stops_an_empty_match():
    check = bag.get_dag("ipl_report").get_task("match_day.check_data").python_callable
    with pytest.raises(ValueError):
        check({"date": "2026-05-31", "runs": {}})


def test_a_rest_day_takes_the_other_road():
    has_match = bag.get_dag("ipl_report").get_task("match_day.has_match").python_callable
    assert has_match("/tmp/ipl_json.zip", "2026-05-30") == "match_day.no_match_today"
    assert has_match("/tmp/ipl_json.zip", "2026-05-31") == "match_day.count_runs"
