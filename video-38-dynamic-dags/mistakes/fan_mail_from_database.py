"""Ep 38, the mistake: the list of teams comes from our database, at the top of the file."""
import pendulum
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

TEAMS = dict(PostgresHook("ipl_db").get_records("SELECT short, emails FROM fan_lists"))


def make_dag(team, emails):
    @dag(dag_id=f"fan_mail_{team}", schedule="0 8 * * *",
         start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
    def fan_mail():
        @task
        def send():
            print("fan mail for", team, "to", emails)

        send()

    return fan_mail()


for team, emails in TEAMS.items():
    make_dag(team, emails)
