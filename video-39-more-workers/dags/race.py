"""Ep 39: 96 steps, each one only sleeps 20 seconds. So we measure waiting, not computing."""
import time
import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False, max_active_tasks=32)
def race():
    @task
    def sleep_20(number):
        time.sleep(20)

    sleep_20.expand(number=list(range(96)))


race()
