"""Phase 2, Episode 6: the same 20 sensors, deferrable. The triggerer waits, and the worker slots stay free."""
import pendulum
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag

FILES = [f"/opt/airflow/data/ipl/incoming/deferred/m{i:02d}.json" for i in range(1, 21)]


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_wait_many_deferrable():
    FileSensor.partial(task_id="wait", poke_interval=15, timeout=1800, deferrable=True).expand(filepath=FILES)


ipl_wait_many_deferrable()
