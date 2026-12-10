"""Phase 2, Episode 1 mistake: an Airflow 2 tutorial import."""
import pendulum
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.sdk import dag


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_old_import():
    PostgresOperator(task_id="create_table", postgres_conn_id="ipl_postgres", sql="SELECT 1")


ipl_old_import()
