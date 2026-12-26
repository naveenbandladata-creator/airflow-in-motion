"""An old Airflow 2 dag. Priya's friend still runs it."""
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

def report(execution_date, **context):
    print("report for", execution_date, "previous day", context["prev_ds"])

with DAG("old_report", schedule_interval="@daily",
         start_date=datetime(2026, 5, 1), catchup=False) as dag:
    hello = BashOperator(task_id="hello", bash_command="echo next run: {{ next_ds }}")
    make = PythonOperator(task_id="report", python_callable=report)
    hello >> make
