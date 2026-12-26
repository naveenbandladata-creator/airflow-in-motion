"""An old Airflow 2 dag. Priya's friend still runs it."""
from datetime import datetime, timedelta
from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator

def report(logical_date, **context):
    print("report for", logical_date, "previous day", (logical_date - timedelta(days=1)).date())

with DAG("old_report", schedule="@daily",
         start_date=datetime(2026, 5, 1), catchup=False) as dag:
    hello = BashOperator(task_id="hello", bash_command="echo next run: {{ macros.ds_add(ds, 1) }}")
    make = PythonOperator(task_id="report", python_callable=report)
    hello >> make
