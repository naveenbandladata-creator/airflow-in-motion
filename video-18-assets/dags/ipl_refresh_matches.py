"""Phase 2, Episode 7: producer of the asset ipl_matches."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from ipl_lib.assets import MATCHES


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_refresh_matches():
    @task(outlets=[MATCHES])
    def load_matches():
        n = PostgresHook(postgres_conn_id="ipl_postgres").get_first("SELECT count(*) FROM matches")[0]
        print(f"matches table ready: {n} matches")

    load_matches()


ipl_refresh_matches()
