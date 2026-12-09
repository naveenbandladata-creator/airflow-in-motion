"""Test: a task that always fails, to see how long Airflow waits between tries."""
from datetime import datetime, timedelta
from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False, tags=["airflow-in-motion"])
def retry_backoff_test():

    @task(retries=3, retry_delay=timedelta(seconds=10), retry_exponential_backoff=True)
    def always_fails():
        raise ConnectionError("API is down (simulated: this test task always fails)")

    always_fails()


retry_backoff_test()
