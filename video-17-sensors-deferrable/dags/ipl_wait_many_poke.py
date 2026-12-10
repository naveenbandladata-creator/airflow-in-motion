"""Phase 2, Episode 6: 20 sensors in the default (poke) mode. Each one holds a worker slot while it waits."""
import pendulum
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag

FILES = [f"/opt/airflow/data/ipl/incoming/poke/m{i:02d}.json" for i in range(1, 21)]


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_wait_many_poke():
    FileSensor.partial(task_id="wait", poke_interval=15, timeout=1800).expand(filepath=FILES)


ipl_wait_many_poke()
