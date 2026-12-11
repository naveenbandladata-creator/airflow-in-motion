"""Phase 3, Episode 3: data quality checks that must pass before anyone sees the numbers."""
import pendulum
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLColumnCheckOperator, SQLTableCheckOperator
from airflow.sdk import Asset, dag, task, task_group

CHECKED_BALLS = Asset("ipl_balls_checked")


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-3"])
def ipl_quality():

    @task_group
    def checks():
        SQLColumnCheckOperator(
            task_id="match_columns", conn_id="ipl_postgres", table="matches",
            column_mapping={"match_id": {"null_check": {"equal_to": 0}, "unique_check": {"equal_to": 0}}},
        )
        SQLTableCheckOperator(
            task_id="match_rules", conn_id="ipl_postgres", table="matches",
            checks={
                "at_least_1243_matches": {"check_statement": "COUNT(*) >= 1243"},
                "winner_is_one_of_the_teams": {"check_statement":
                    "SUM(CASE WHEN winner IS NOT NULL AND winner NOT IN (team1, team2) THEN 1 ELSE 0 END) = 0"},
            },
        )
        SQLColumnCheckOperator(
            task_id="ball_columns", conn_id="ipl_postgres", table="deliveries",
            column_mapping={
                "runs_batter": {"min": {"geq_to": 0}, "max": {"leq_to": 6}},
                "over_no": {"min": {"geq_to": 0}, "max": {"leq_to": 19}},
            },
        )
        SQLTableCheckOperator(
            task_id="ball_rules", conn_id="ipl_postgres", table="deliveries",
            checks={"one_row_per_ball": {"check_statement":
                "COUNT(*) = COUNT(DISTINCT (match_id, innings, over_no, ball_no))"}},
        )
        SQLCheckOperator(
            task_id="every_ball_has_a_match", conn_id="ipl_postgres",
            sql="SELECT COUNT(*) = 0 FROM deliveries d WHERE NOT EXISTS (SELECT 1 FROM matches m WHERE m.match_id = d.match_id)",
        )

    @task(outlets=[CHECKED_BALLS])
    def publish():
        print("all checks passed: the leaderboard may use this data")

    checks() >> publish()


ipl_quality()
