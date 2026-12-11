"""Phase 3 project: IPL Platform v3. Files land in S3, get loaded, checked, transformed by Spark and dbt,
approved by a person, then published. Every login comes from Vault."""
import json, os
import pendulum
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.common.sql.operators.sql import SQLColumnCheckOperator, SQLTableCheckOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import Asset, dag, task, task_group
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping
from docker.types import Mount
from ipl_operators import TableRowCountOperator

BUCKET, PREFIX = "ipl-landing", "2026/"
HOST = os.environ["HOST_PROJECT_DIR"]
PUBLISHED = Asset("ipl_platform_v3_published")
profile = ProfileConfig(profile_name="ipl", target_name="dev",
                        profile_mapping=PostgresUserPasswordProfileMapping(conn_id="ipl_dbt", profile_args={"schema": "analytics"}))


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False,
     default_args={"retries": 1, "retry_delay": pendulum.duration(seconds=30)}, tags=["ipl", "phase-3", "project"])
def ipl_platform_v3():
    # 1. wait for the partner's marker (Episode 28)
    wait = S3KeySensor(task_id="wait_for_files", aws_conn_id="ipl_s3", bucket_name=BUCKET, bucket_key=PREFIX + "_SUCCESS",
                       deferrable=True, poke_interval=30, timeout=60 * 60 * 6)

    # 2. load every file, safe to rerun
    @task
    def load_results():
        s3 = S3Hook(aws_conn_id="ipl_s3")
        keys = [k for k in s3.list_keys(bucket_name=BUCKET, prefix=PREFIX) if k.endswith(".json")]
        rows = []
        for k in keys:
            info = json.loads(s3.read_key(k, bucket_name=BUCKET))["info"]
            rows.append([int(k.split("/")[1].removesuffix(".json")), info["dates"][0], info["teams"][0], info["teams"][1],
                         info["outcome"].get("winner"), info.get("venue")])
        pg = PostgresHook(postgres_conn_id="ipl_dbt")
        pg.run("""CREATE TABLE IF NOT EXISTS analytics.match_results_2026 (
                    match_id int PRIMARY KEY, match_date date, team1 text, team2 text, winner text, venue text)""")
        pg.insert_rows("analytics.match_results_2026", rows, replace=True, replace_index="match_id",
                       target_fields=["match_id", "match_date", "team1", "team2", "winner", "venue"])
        return len(keys)

    # 3. check before anything uses it (Episode 25)
    @task_group
    def checks():
        SQLColumnCheckOperator(task_id="result_columns", conn_id="ipl_dbt", table="analytics.match_results_2026",
                               column_mapping={"match_id": {"null_check": {"equal_to": 0}, "unique_check": {"equal_to": 0}}})
        SQLTableCheckOperator(task_id="result_rules", conn_id="ipl_dbt", table="analytics.match_results_2026",
                              checks={"all_74_matches": {"check_statement": "COUNT(*) = 74"},
                                      "winner_is_a_team": {"check_statement":
                                          "SUM(CASE WHEN winner IS NOT NULL AND winner NOT IN (team1, team2) THEN 1 ELSE 0 END) = 0"}})

    # 4. Spark in its own container (Episode 29)
    spark = DockerOperator(task_id="spark_toss_by_season", image="apache/spark:4.0.1",
                           command="/opt/spark/bin/spark-submit --master local[2] /jobs/toss.py",
                           mounts=[Mount(source=f"{HOST}/dags/spark_jobs", target="/jobs", type="bind", read_only=True),
                                   Mount(source=f"{HOST}/data/ipl", target="/data", type="bind")],
                           docker_url="unix://var/run/docker.sock", mount_tmp_dir=False, auto_remove="success", user="spark:0")

    # 5. dbt models as tasks (Episode 27)
    dbt = DbtTaskGroup(group_id="dbt", project_config=ProjectConfig("/opt/airflow/dags/dbt/ipl"), profile_config=profile,
                       execution_config=ExecutionConfig(dbt_executable_path="/opt/airflow/dbt_venv/bin/dbt"))

    # 6. our own operator, then a person (Episode 31)
    count = TableRowCountOperator(task_id="count_orange_cap", table="analytics.orange_cap", min_rows=19)
    approve = ApprovalOperator(task_id="approve_publish", subject="Publish IPL Platform v3?",
                               body="{{ ti.xcom_pull(task_ids='load_results') }} files loaded, "
                                    "{{ ti.xcom_pull(task_ids='count_orange_cap') }} orange cap seasons. Publish?")

    @task(outlets=[PUBLISHED])
    def publish():
        print("published IPL Platform v3")

    loaded = load_results()
    wait >> loaded >> checks() >> [spark, dbt]
    [spark, dbt] >> count >> approve >> publish()


ipl_platform_v3()
