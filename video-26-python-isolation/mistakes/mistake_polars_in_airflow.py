"""Phase 3, Episode 4 (mistake): a task that needs a package Airflow does not have."""
import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-3"])
def ipl_polars_mistake():
    @task
    def top_scorers():
        import polars as pl
        print(pl.__version__)

    top_scorers()


ipl_polars_mistake()
