"""IPL top run scorers per season. Team project for Git & GitHub in Motion, Phase 4."""
import pendulum
from airflow.sdk import dag, task

CONN = "ipl_postgres"


@dag(
    schedule="0 8 * * *",                      # 08:00 India time, after ipl_load
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    tags=["ipl", "team-project"],
)
def ipl_top_scorers():

    @task
    def top_scorers():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        return PostgresHook(postgres_conn_id=CONN).get_records("""
            SELECT season, batter, SUM(runs_batter) AS runs
            FROM balls WHERE batter IS NOT NULL
            GROUP BY season, batter
            ORDER BY season, runs DESC""")

    top_scorers()


ipl_top_scorers()
