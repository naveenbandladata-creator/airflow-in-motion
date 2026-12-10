"""Phase 2, Episode 3: branching and trigger rules.
Every morning: were there IPL matches yesterday? Yes -> load the day. No -> skip it. Then notify."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, get_current_context, task


@dag(schedule="0 8 * * *", start_date=pendulum.datetime(2026, 3, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"],
     params={"break_load": Param(False, type="boolean", description="Make load_day fail, to test the alert")})
def ipl_day_branch():
    @task
    def count_matches():
        day = get_current_context()["logical_date"].in_timezone("Asia/Kolkata").date()
        n = PostgresHook(postgres_conn_id="ipl_postgres").get_first(
            "SELECT count(*) FROM matches WHERE match_date = %s", parameters=(day,))[0]
        print(f"{day}: {n} match(es)")
        return {"day": str(day), "matches": n}

    @task.branch
    def choose(info):
        return "load_day" if info["matches"] > 0 else "no_matches"

    @task
    def load_day(info):
        if get_current_context()["params"]["break_load"]:
            raise RuntimeError("load_day broken on purpose (break_load=True)")
        rows = PostgresHook(postgres_conn_id="ipl_postgres").get_records(
            "SELECT team1, team2, winner FROM matches WHERE match_date = %s", parameters=(info["day"],))
        for t1, t2, w in rows:
            print(f"{t1} vs {t2}: {w or 'no result'}")

    @task
    def no_matches(info):
        print(f"{info['day']}: no IPL match, nothing to load")

    @task(trigger_rule="none_failed_min_one_success")
    def notify(info):
        print(f"report ready for {info['day']}")

    @task(trigger_rule="one_failed")
    def alert(info):
        print(f"ALERT: loading {info['day']} failed")

    info = count_matches()
    picked = choose(info)
    paths = [load_day(info), no_matches(info)]
    picked >> paths >> notify(info)
    paths >> alert(info)


ipl_day_branch()
