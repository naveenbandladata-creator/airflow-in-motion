"""Phase 2, Episode 4: expand over two lists = every combination."""
import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_map_cross():
    @task
    def show(season, top_n):
        print(f"season {season}, top {top_n}")

    show.expand(season=["2025", "2026"], top_n=[1, 3])


ipl_map_cross()
