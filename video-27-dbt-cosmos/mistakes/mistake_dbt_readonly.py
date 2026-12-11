"""Phase 3, Episode 5 (mistake): run dbt with the read-only warehouse user."""
import pendulum
from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping

profile = ProfileConfig(
    profile_name="ipl",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(conn_id="ipl_warehouse", profile_args={"schema": "analytics"}),
)

ipl_dbt = DbtDag(
    dag_id="ipl_dbt_reader",
    project_config=ProjectConfig("/opt/airflow/dags/dbt/ipl"),
    profile_config=profile,
    execution_config=ExecutionConfig(dbt_executable_path="/opt/airflow/dbt_venv/bin/dbt"),
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    tags=["ipl", "phase-3", "dbt"],
)
