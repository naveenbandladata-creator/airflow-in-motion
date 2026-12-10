"""Phase 2, Episode 9: the mistake. Database work at the top of the file runs every time Airflow reads the file."""
import pandas as pd
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

SEASONS = PostgresHook(postgres_conn_id="ipl_postgres").get_pandas_df(
    "SELECT DISTINCT season FROM matches ORDER BY season")["season"].tolist()


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_seasons_top_level():
    for s in SEASONS:
        @task(task_id="count_" + s.replace("/", "_"))
        def count(season=s):
            print(season)

        count()


ipl_seasons_top_level()
