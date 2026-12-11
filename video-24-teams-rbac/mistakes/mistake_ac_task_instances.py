"""Phase 2, Episode 8: the Purple Cap race for a season. Debug it with dag.test(), check it with a unit test."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, task
from ipl_lib.bowling import wicket_counts


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "stats-team"],
     access_control={"IPL Stats": {"DAGs": {"can_read", "can_edit"}, "DAG Runs": {"can_read", "can_create"},
                                   "Task Instances": {"can_read"}, "HITL Detail": {"can_read"}}},
     params={"season": Param("2025", type="string")})
def ipl_top_bowlers():
    @task
    def top_bowlers(season):
        rows = PostgresHook(postgres_conn_id="ipl_postgres").get_records(
            "SELECT d.bowler, d.wicket_kind FROM deliveries d JOIN matches m USING (match_id) "
            "WHERE m.season = %s AND NOT d.super_over", parameters=(season,))
        for i, (bowler, n) in enumerate(wicket_counts(rows).most_common(3), 1):
            print(f"{i}. {bowler} {n} wickets")

    top_bowlers("{{ params.season }}")


dag = ipl_top_bowlers()

if __name__ == "__main__":
    dag.test(run_conf={"season": "2025"})
