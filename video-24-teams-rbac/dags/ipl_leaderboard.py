"""Phase 2, Episode 7: consumer. No clock: it runs when the asset ipl_balls gets a new event."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from ipl_lib.assets import BALLS


@dag(schedule=[BALLS], start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "stats-team"],
     access_control={"IPL Stats": {"DAGs": {"can_read", "can_edit"}, "DAG Runs": {"can_read", "can_create"}}},)
def ipl_leaderboard():
    @task
    def all_time_top3(triggering_asset_events=None):
        for asset, events in (triggering_asset_events or {}).items():
            for ev in events:
                print(f"started by {asset.name}: from dag {ev.source_dag_id}, run {ev.source_run_id}")
        rows = PostgresHook(postgres_conn_id="ipl_postgres").get_records(
            "SELECT batter, SUM(runs_batter) FROM deliveries WHERE NOT super_over GROUP BY batter ORDER BY 2 DESC LIMIT 3")
        for i, (name, runs) in enumerate(rows, 1):
            print(f"{i}. {name} {runs}")

    all_time_top3()


ipl_leaderboard()
