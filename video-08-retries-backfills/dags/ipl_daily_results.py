"""Daily IPL results: one row per day. Uses the run's own date, so it can be backfilled.
Needs ipl_load (episode 7). Data: Cricsheet (https://cricsheet.org), ODC-By licence."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task, get_current_context

CONN = "ipl_postgres"


@dag(
    schedule="0 8 * * *",                      # every day at 08:00 India time
    start_date=pendulum.datetime(2026, 3, 1, tz="Asia/Kolkata"),
    catchup=False,
    tags=["ipl", "airflow-in-motion"],
)
def ipl_daily_results():

    @task
    def summarize_day():
        day = get_current_context()["logical_date"].in_timezone("Asia/Kolkata").date()
        hook = PostgresHook(postgres_conn_id=CONN)
        rows = hook.get_records(
            "SELECT team1 || ' vs ' || team2 || ': ' || coalesce(winner, 'no result') FROM matches WHERE match_date = %s",
            parameters=(day,))
        results = "; ".join(r[0] for r in rows) or "no match"
        hook.run("""CREATE TABLE IF NOT EXISTS daily_results (day DATE PRIMARY KEY, matches INT, results TEXT)""")
        hook.run("""INSERT INTO daily_results VALUES (%s, %s, %s)
                    ON CONFLICT (day) DO UPDATE SET matches = EXCLUDED.matches, results = EXCLUDED.results""",
                 parameters=(day, len(rows), results))
        print(day, "->", len(rows), "match(es):", results)

    summarize_day()


ipl_daily_results()
