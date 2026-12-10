"""Phase 2, Episode 7: consumer of TWO assets. Runs only after both have a new event."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from ipl_lib.assets import BALLS, MATCHES


@dag(schedule=(MATCHES & BALLS), start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_season_summary():
    @task
    def summary():
        n = PostgresHook(postgres_conn_id="ipl_postgres").get_first(
            "SELECT count(DISTINCT season) FROM matches")[0]
        print(f"both tables fresh: {n} seasons ready")

    summary()


ipl_season_summary()
