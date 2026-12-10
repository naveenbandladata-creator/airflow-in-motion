"""Phase 2, Episode 4: the common mistake. A plain value passed to expand()."""
import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_map_mistake():
    @task
    def show(season, top_n):
        print(f"season {season}, top {top_n}")

    show.expand(season=["2025", "2026"], top_n=1)


ipl_map_mistake()
