"""IPL Platform v2, part 2: runs when new balls are loaded. Check, rank, then branch: is the season over?"""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task, task_group
from ipl_lib.platform import PLATFORM_BALLS

BOWLER_WICKETS = "('bowled', 'caught', 'lbw', 'stumped', 'caught and bowled', 'hit wicket')"


def q(sql):
    return PostgresHook(postgres_conn_id="ipl_postgres").get_records(sql)


@dag(schedule=[PLATFORM_BALLS], start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False,
     tags=["ipl", "platform-v2"])
def ipl_platform_standings():

    @task_group
    def checks():
        @task
        def no_duplicate_balls():
            n = q("SELECT count(*) FROM (SELECT match_id, innings, over_no, ball_no FROM p2_balls "
                  "GROUP BY 1, 2, 3, 4 HAVING count(*) > 1) d")[0][0]
            print(f"{n} duplicate balls")
            assert n == 0, f"{n} duplicate balls"

        @task
        def every_match_has_balls():
            n = q("SELECT count(*) FROM p2_matches m WHERE NOT EXISTS (SELECT 1 FROM p2_balls b WHERE b.match_id = m.match_id)")[0][0]
            print(f"{n} matches without balls")
            assert n == 0

        no_duplicate_balls()
        every_match_has_balls()

    @task
    def leaders():
        print(f"{q('SELECT count(*) FROM p2_matches')[0][0]} playoff matches, {q('SELECT count(*) FROM p2_balls')[0][0]} balls")
        for name, runs in q("SELECT batter, SUM(runs_batter) FROM p2_balls WHERE NOT super_over GROUP BY 1 ORDER BY 2 DESC LIMIT 3"):
            print(f"runs: {name} {runs}")
        for name, w in q(f"SELECT bowler, count(*) FROM p2_balls WHERE NOT super_over AND wicket_kind IN {BOWLER_WICKETS} "
                         "GROUP BY 1 ORDER BY 2 DESC LIMIT 3"):
            print(f"wickets: {name} {w}")

    @task.branch
    def season_over():
        return "crown_champion" if q("SELECT count(*) FROM p2_matches WHERE stage = 'Final'")[0][0] else "next_match"

    @task
    def crown_champion():
        winner = q("SELECT winner FROM p2_matches WHERE stage = 'Final'")[0][0]
        print(f"Champions: {winner}")

    @task
    def next_match():
        print(f"season continues, latest: {q('SELECT stage, winner FROM p2_matches ORDER BY match_date DESC LIMIT 1')[0]}")

    @task(trigger_rule="none_failed_min_one_success")
    def done():
        print("standings ready")

    checks() >> leaders() >> season_over() >> [crown_champion(), next_match()] >> done()


ipl_platform_standings()
