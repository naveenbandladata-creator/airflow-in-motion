# MISTAKE: {{ ds }} fails for runs with no logical date (airflow dags trigger, REST API without a date):
# jinja2.exceptions.UndefinedError: 'ds' is undefined. Works for every run: {{ dag_run.run_after | ds }}
"""Phase 2, Episode 2: templating, params and variables.
Run the same dag for any IPL season, from the Trigger form."""
import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, Variable, dag, task

# Cricsheet labels three seasons differently: 2008 = "2007/08", 2010 = "2009/10", 2020 = "2020/21"
SEASONS = ["2026", "2025", "2024", "2023", "2022", "2021", "2020/21", "2019", "2018", "2017", "2016", "2015",
           "2014", "2013", "2012", "2011", "2009/10", "2009", "2007/08"]


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    tags=["ipl", "phase-2"],
    params={
        "season": Param("2026", type="string", enum=SEASONS, description="Which IPL season (as Cricsheet labels it)"),
        "top_n": Param(5, type="integer", minimum=1, maximum=20, description="How many players"),
    },
)
def ipl_season_report():
    hello = BashOperator(
        task_id="hello",
        bash_command="echo 'season={{ params.season }} top_n={{ params.top_n }} run_id={{ run_id }} ds={{ ds }}'",
    )

    top_scorers = SQLExecuteQueryOperator(
        task_id="top_scorers",
        conn_id="ipl_postgres",
        sql="""
            SELECT d.batter, SUM(d.runs_batter) AS runs
            FROM deliveries d JOIN matches m ON m.match_id = d.match_id
            WHERE m.season = %(season)s AND NOT d.super_over
            GROUP BY d.batter ORDER BY runs DESC LIMIT %(top_n)s;
        """,
        parameters={"season": "{{ params.season }}", "top_n": "{{ params.top_n }}"},
    )

    @task
    def report(rows, season: str):
        title = Variable.get("ipl_report_title", default="IPL report")
        print(f"{title}: season {season}")
        for i, (name, runs) in enumerate(rows, start=1):
            print(f"{i}. {name} {runs}")
        print("not rendered inside a function: {{ params.season }}")

    hello >> report(top_scorers.output, season="{{ params.season }}")


ipl_season_report()
