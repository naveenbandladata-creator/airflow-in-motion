"""Ep 46: kill the worker in the middle of these steps. One has a retry, the other has none."""
import time
import pendulum
from datetime import timedelta
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def two_steps():
    @task(retries=1, retry_delay=timedelta(seconds=5))
    def with_retry():
        time.sleep(90)
        print("done")

    @task(retries=0)
    def without_retry():
        time.sleep(90)
        print("done")

    with_retry()
    without_retry()


two_steps()
