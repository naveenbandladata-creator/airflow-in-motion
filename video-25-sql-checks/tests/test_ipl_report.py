import sys

import pytest
from airflow.dag_processing.dagbag import DagBag

sys.path.insert(0, "/opt/airflow/dags")  # so the dags find ipl_common.py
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


def test_nothing_is_published_before_the_check():
    dag = bag.get_dag("ipl_report")
    publish = dag.get_task("match_day.save_checked.publish")
    assert "match_day.save_checked.check_stage" in publish.upstream_task_ids
    assert "match_day.save_checked.publish" in dag.get_task("data_ready").upstream_task_ids


def test_the_morning_run_reports_yesterday():
    count = bag.get_dag("ipl_report").get_task("match_day.count_runs")
    assert count.op_kwargs["day"] == "{{ macros.ds_add(ds, -1) }}"


def test_old_seasons_do_not_send_an_email():
    assets = [a.name for t in bag.get_dag("ipl_seasons").tasks for a in t.outlets]
    assert assets == ["ipl_history"]
