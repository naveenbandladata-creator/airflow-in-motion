"""Phase 3, Episode 3: the first version. Two checks that sound right, run against the real data."""
import pendulum
from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator, SQLTableCheckOperator
from airflow.sdk import dag


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-3"])
def ipl_quality_naive():
    SQLColumnCheckOperator(
        task_id="every_match_has_a_winner", conn_id="ipl_postgres", table="matches",
        column_mapping={"winner": {"null_check": {"equal_to": 0}}},
    )
    SQLTableCheckOperator(
        task_id="runs_are_0_to_4_or_6", conn_id="ipl_postgres", table="deliveries",
        checks={"valid_runs": {"check_statement": "SUM(CASE WHEN runs_batter NOT IN (0, 1, 2, 3, 4, 6) THEN 1 ELSE 0 END) = 0"}},
    )


ipl_quality_naive()
