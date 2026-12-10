# Default short circuit: on a day with no match, clean_up (trigger_rule="all_done") is skipped too.
"""Phase 2, Episode 3: short circuit. No matches -> stop here."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 3, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_day_short():
    @task.short_circuit
    def has_matches():
        day = get_current_context()["logical_date"].in_timezone("Asia/Kolkata").date()
        n = PostgresHook(postgres_conn_id="ipl_postgres").get_first(
            "SELECT count(*) FROM matches WHERE match_date = %s", parameters=(day,))[0]
        print(f"{day}: {n} match(es)")
        return n > 0

    @task
    def load_day():
        print("loading the day")

    @task(trigger_rule="all_done")
    def clean_up():
        print("clean up: runs whatever happened?")

    has_matches() >> load_day() >> clean_up()


ipl_day_short()
