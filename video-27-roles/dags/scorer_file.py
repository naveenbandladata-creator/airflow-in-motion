import json
import pendulum
from datetime import timedelta
from airflow.sdk import dag, task
from airflow.providers.standard.sensors.filesystem import FileSensor

TEAM = {"Analyst": {
    "DAGs": {"can_read", "can_edit"},
    "DAG Runs": {"can_read", "can_create"},
}}

@dag(schedule=None, start_date=pendulum.datetime(2008, 4, 18, tz="Asia/Kolkata"), access_control=TEAM)
def scorer_file():
    @task
    def read_file(day):
        with open(f"/opt/airflow/incoming/{day}.json") as f:
            match = json.load(f)
        print("read:", " vs ".join(match["info"]["teams"]))

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        filepath="{{ ds }}.json",
        poke_interval=10,
        timeout=30 * 60,
        deferrable=True,
    )
    wait_for_file >> read_file(day="{{ ds }}")

scorer_file()
