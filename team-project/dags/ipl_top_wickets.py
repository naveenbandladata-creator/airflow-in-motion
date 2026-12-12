"""IPL top wicket takers per season. Team project for Git & GitHub in Motion, Phase 4."""
import pendulum
from airflow.sdk import dag, task

CONN = "ipl_postgres"


@dag(
    schedule="0 8 * * *",                      # 08:00 India time, after ipl_load
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    tags=["ipl", "team-project", "wickets"],
)
def ipl_top_wickets():

    @task
    def top_wickets():
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        return PostgresHook(postgres_conn_id=CONN).get_records("""
            SELECT season, bowler, COUNT(*) AS wickets
            FROM balls WHERE wicket_kind IS NOT NULL
            GROUP BY season, bowler
            ORDER BY season, wickets DESC""")

    top_wickets()


ipl_top_wickets()
