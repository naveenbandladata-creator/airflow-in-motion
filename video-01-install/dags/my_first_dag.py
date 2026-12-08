from datetime import datetime
from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False, tags=["airflow-in-motion"])
def my_first_dag():
    @task
    def say_hello():
        print("Hello from my first DAG")

    say_hello()


my_first_dag()
