"""One dag for every team in teams.json. A new team = one new line there, no new Python file."""
import json
from pathlib import Path
import pendulum
from airflow.sdk import dag, task

TEAMS = json.loads((Path(__file__).parent / "teams.json").read_text())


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
