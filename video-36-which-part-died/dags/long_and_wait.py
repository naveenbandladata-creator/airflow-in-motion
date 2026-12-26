import time
import pendulum
from datetime import timedelta
from airflow.sdk import dag, task
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def wait_a_little():
    TimeDeltaSensor(task_id="wait_10_seconds", delta=timedelta(seconds=10), deferrable=True)


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def long_step():
    @task
    def work():
        for i in range(18):
            print("still working", i, flush=True)
            time.sleep(5)

    work()


wait_a_little()
long_step()
