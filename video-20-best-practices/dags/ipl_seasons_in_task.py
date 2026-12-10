"""Phase 2, Episode 9: the fix. The database is read inside a task, at run time, and the copies come from mapping."""
import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_seasons_in_task():
    @task
    def list_seasons():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        rows = PostgresHook(postgres_conn_id="ipl_postgres").get_records("SELECT DISTINCT season FROM matches ORDER BY season")
        return [r[0] for r in rows]

    @task
    def count(season):
        print(season)

    count.expand(season=list_seasons())


ipl_seasons_in_task()
