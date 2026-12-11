"""Phase 3, Episode 5: a dbt project, run by Airflow through Cosmos. Every model becomes a task."""
import pendulum
from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import SourceRenderingBehavior
from cosmos.profiles import PostgresUserPasswordProfileMapping

profile = ProfileConfig(
    profile_name="ipl",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(conn_id="ipl_dbt", profile_args={"schema": "analytics"}),
)

ipl_dbt = DbtDag(
    dag_id="ipl_dbt",
    project_config=ProjectConfig("/opt/airflow/dags/dbt/ipl"),
    profile_config=profile,
    execution_config=ExecutionConfig(dbt_executable_path="/opt/airflow/dbt_venv/bin/dbt"),
    # show the sources too, with their tests (Cosmos hides them by default)
    render_config=RenderConfig(source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS),
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    tags=["ipl", "phase-3", "dbt"],
)
