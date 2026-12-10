"""Phase 2, Episode 7: the mistake. A hyphen instead of an underscore. No error, and it never runs."""
import pendulum
from airflow.sdk import Asset, dag, task


@dag(schedule=[Asset("ipl-balls")], start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_leaderboard_typo():
    @task
    def all_time_top3():
        print("this never prints")

    all_time_top3()


ipl_leaderboard_typo()
