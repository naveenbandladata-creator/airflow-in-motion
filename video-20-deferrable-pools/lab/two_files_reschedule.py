import json
import pendulum
from datetime import timedelta
from airflow.sdk import dag, task
from airflow.providers.standard.sensors.filesystem import FileSensor

@dag(schedule=None, start_date=pendulum.datetime(2008, 4, 18, tz="Asia/Kolkata"))
def two_files():
    for name in ["scorer", "umpire"]:
        FileSensor(
            task_id=f"wait_{name}", filepath=f"{name}.json",
            poke_interval=10, timeout=600, pool="lab_pool",
            mode="reschedule",
        )

    @task(pool="lab_pool", priority_weight=1)
    def report():
        print("REPORT: sent")

    report()

two_files()
