"""Phase 2, Episode 5: task groups, and one dag starting another."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, dag, task, task_group

SEASONS = ["2007/08", "2009", "2009/10", "2011", "2012", "2013", "2014", "2015", "2016", "2017", "2018", "2019",
           "2020/21", "2021", "2022", "2023", "2024", "2025", "2026"]
BOWLER_WICKETS = "('bowled', 'caught', 'lbw', 'stumped', 'caught and bowled', 'hit wicket')"


def one(sql, season):
    return PostgresHook(postgres_conn_id="ipl_postgres").get_first(sql, parameters=(season,))


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"],
     params={"season": Param("2025", type="string", enum=SEASONS)})
def ipl_season_wrap():

    @task_group
    def checks(season):
        @task
        def matches_loaded(season):
            n = one("SELECT count(*) FROM matches WHERE season = %s", season)[0]
            print(f"{n} matches in {season}")
            if n == 0:
                raise ValueError(f"no matches for {season}")

        @task
        def balls_loaded(season):
            n = one("SELECT count(*) FROM deliveries d JOIN matches m USING (match_id) WHERE m.season = %s", season)[0]
            print(f"{n} balls in {season}")
            if n == 0:
                raise ValueError(f"no balls for {season}")

        @task
        def no_missing_batter(season):
            n = one("SELECT count(*) FROM deliveries d JOIN matches m USING (match_id) "
                    "WHERE m.season = %s AND d.batter IS NULL", season)[0]
            print(f"{n} balls without a batter")
            if n:
                raise ValueError(f"{n} balls without a batter")

        matches_loaded(season) >> [balls_loaded(season), no_missing_batter(season)]

    @task_group
    def awards(season):
        @task
        def orange_cap(season):
            r = one("SELECT d.batter, SUM(d.runs_batter) FROM deliveries d JOIN matches m USING (match_id) "
                    "WHERE m.season = %s AND NOT d.super_over GROUP BY d.batter ORDER BY 2 DESC LIMIT 1", season)
            print(f"Orange Cap {season}: {r[0]} {r[1]} runs")
            return list(r)

        @task
        def purple_cap(season):
            r = one("SELECT d.bowler, count(*) FROM deliveries d JOIN matches m USING (match_id) "
                    f"WHERE m.season = %s AND NOT d.super_over AND d.wicket_kind IN {BOWLER_WICKETS} "
                    "GROUP BY d.bowler ORDER BY 2 DESC LIMIT 1", season)
            print(f"Purple Cap {season}: {r[0]} {r[1]} wickets")
            return list(r)

        orange_cap(season)
        purple_cap(season)

    season = "{{ params.season }}"
    report = TriggerDagRunOperator(
        task_id="run_season_report",
        trigger_dag_id="ipl_season_report",
        conf={"season": "{{ params.season }}", "top_n": 3},
        wait_for_completion=True,
        poke_interval=10,
    )
    checks(season) >> awards(season) >> report


ipl_season_wrap()
