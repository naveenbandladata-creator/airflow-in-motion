"""Phase 2, Episode 9: a task that hangs. execution_timeout stops it instead of letting it hold a slot forever."""
import time
from datetime import timedelta
import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_timeout_demo():
    @task(execution_timeout=timedelta(seconds=20))
    def stuck_download():
        print("waiting for a server that never answers ...")
        time.sleep(600)

    stuck_download()


ipl_timeout_demo()
