"""Phase 3, Episode 7 (mistake): mount paths as the worker sees them. Docker cannot find them."""
import csv, glob
import pendulum
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from docker.types import Mount

# First try: the paths as the worker sees them
JOBS = "/opt/airflow/dags/spark_jobs"
DATA = "/opt/airflow/data/ipl"


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-3", "spark"])
def ipl_spark_worker_paths():
    spark_job = DockerOperator(
        task_id="toss_by_season",
        image="apache/spark:4.0.1",
        command="/opt/spark/bin/spark-submit --master local[2] /jobs/toss.py",
        mounts=[Mount(source=JOBS, target="/jobs", type="bind", read_only=True),
                Mount(source=DATA, target="/data", type="bind")],
        docker_url="unix://var/run/docker.sock",
        mount_tmp_dir=False,
        auto_remove="success",
    )

    @task
    def load():
        path = glob.glob("/opt/airflow/data/ipl/out/toss_by_season/part-*.csv")[0]
        rows = [(r["season"], int(r["matches"]), int(r["toss_winner_won"]), int(r["chose_to_field"])) for r in csv.DictReader(open(path))]
        pg = PostgresHook(postgres_conn_id="ipl_dbt")
        pg.run("CREATE TABLE IF NOT EXISTS analytics.toss_by_season (season text PRIMARY KEY, matches int, toss_winner_won int, chose_to_field int)")
        pg.insert_rows("analytics.toss_by_season", rows, replace=True, replace_index="season",
                       target_fields=["season", "matches", "toss_winner_won", "chose_to_field"])
        print(f"upserted {len(rows)} seasons")

    spark_job >> load()


ipl_spark_worker_paths()
