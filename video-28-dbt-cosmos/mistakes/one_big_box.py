"""The mistake from Ep 28: all of dbt in one step. The password comes from our connection."""
import pendulum
from datetime import timedelta
from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator

PROFILE = """mkdir -p /tmp/dbt_one && cat > /tmp/dbt_one/profiles.yml <<END
ipl:
  target: prod
  outputs:
    prod: {type: postgres, host: $H, port: 5432, user: $U, password: "{{ '{{' }} env_var('DBT_PW') {{ '}}' }}", dbname: ipl, schema: analytics, threads: 1}
END
"""


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def one_big_box():
    BashOperator(
        task_id="run_dbt", retries=1, retry_delay=timedelta(seconds=5),
        bash_command=PROFILE + "/opt/airflow/dbt_venv/bin/dbt run --project-dir /opt/airflow/dags/ipl_dbt --profiles-dir /tmp/dbt_one",
        env={"H": "{{ conn.ipl_db.host }}", "U": "{{ conn.ipl_db.login }}", "DBT_PW": "{{ conn.ipl_db.password }}"},
        append_env=True,
    )


one_big_box()
