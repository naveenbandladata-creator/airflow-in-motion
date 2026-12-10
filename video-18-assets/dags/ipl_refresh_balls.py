"""Phase 2, Episode 7: producer. When load_balls succeeds, Airflow records an event for the asset ipl_balls."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, get_current_context, task
from ipl_lib.assets import BALLS


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"],
     params={"break_it": Param(False, type="boolean")})
def ipl_refresh_balls():
    @task(outlets=[BALLS])
    def load_balls():
        if get_current_context()["params"]["break_it"]:
            raise RuntimeError("load failed on purpose")
        n = PostgresHook(postgres_conn_id="ipl_postgres").get_first("SELECT count(*) FROM deliveries")[0]
        print(f"deliveries table ready: {n} balls")

    load_balls()


ipl_refresh_balls()
