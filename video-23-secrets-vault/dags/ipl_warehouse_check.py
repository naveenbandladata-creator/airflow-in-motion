"""Phase 3, Episode 1: read the warehouse with a connection that lives only in Vault."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable, dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-3"])
def ipl_warehouse_check():
    @task
    def who_am_i():
        user, matches = PostgresHook(postgres_conn_id="ipl_warehouse").get_first(
            "SELECT current_user, count(*) FROM matches")
        print(f"connected as {user}: {matches} matches")
        print("report title:", Variable.get("ipl_report_title"))

    who_am_i()


ipl_warehouse_check()
