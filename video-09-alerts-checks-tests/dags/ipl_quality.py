"""Episode 9: data checks + a failure alert for the IPL pipeline.

Runs at 07:45 India time, after ipl_load (07:30).
The alert writes to data/alerts.log and to the task log. In a real job you
would send it to Slack, Teams or email instead (see the video).
"""
from datetime import datetime

import pendulum
from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator, SQLTableCheckOperator
from airflow.sdk import dag

ALERT_FILE = "/opt/airflow/data/alerts.log"


def alert(context):
    ti = context["ti"]
    msg = (f"{datetime.now():%Y-%m-%d %H:%M:%S} ALERT  dag={ti.dag_id}  task={ti.task_id}  "
           f"error={context.get('exception')}")
    print(msg)
    with open(ALERT_FILE, "a") as f:
        f.write(msg + "\n")


@dag(
    schedule="45 7 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    default_args={"retries": 0, "on_failure_callback": alert},
    tags=["ipl", "episode-9"],
)
def ipl_quality():
    columns = SQLColumnCheckOperator(
        task_id="check_columns",
        conn_id="ipl_postgres",
        table="matches",
        column_mapping={
            "match_id": {"null_check": {"equal_to": 0}, "unique_check": {"equal_to": 0}},
            "match_date": {"null_check": {"equal_to": 0}},
            "team1": {"null_check": {"equal_to": 0}},
            "team2": {"null_check": {"equal_to": 0}},
        },
    )
    rules = SQLTableCheckOperator(
        task_id="check_rules",
        conn_id="ipl_postgres",
        table="matches",
        checks={
            "winner_is_a_team": {"check_statement": "winner IS NULL OR winner IN (team1, team2)"},
            "has_matches": {"check_statement": "COUNT(*) >= 1000"},
        },
    )
    columns >> rules


ipl_quality()
