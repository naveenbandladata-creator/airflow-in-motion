"""Phase 2, Episode 6: what happens when the file never comes."""
import pendulum
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag

MISSING = "/opt/airflow/data/ipl/incoming/never.json"


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_wait_timeout():
    FileSensor(task_id="hard_fail", filepath=MISSING, poke_interval=10, timeout=30)
    FileSensor(task_id="soft_fail", filepath=MISSING, poke_interval=10, timeout=30, soft_fail=True)


ipl_wait_timeout()
