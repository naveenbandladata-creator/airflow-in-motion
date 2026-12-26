from pathlib import Path
import pendulum
from airflow.sdk import dag
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping
from ipl_common import BATTING


@dag(schedule=[BATTING], start_date=pendulum.datetime(2008, 4, 18, tz="Asia/Kolkata"), catchup=False)
def ipl_tables():
    DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(Path(__file__).parent / "ipl_dbt"),
        profile_config=ProfileConfig(
            profile_name="ipl",
            target_name="prod",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="ipl_db", profile_args={"schema": "analytics"},
            ),
        ),
        execution_config=ExecutionConfig(dbt_executable_path="/opt/airflow/dbt_venv/bin/dbt"),
    )


ipl_tables()
