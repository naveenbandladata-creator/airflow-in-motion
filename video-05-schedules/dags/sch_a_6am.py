from datetime import datetime
from airflow.sdk import dag, task


@dag(schedule="0 6 * * *", start_date=datetime(2026, 12, 1), catchup=False, tags=["ep5-test"])
def sch_a_6am():
    @task
    def hello():
        print("ran")

    hello()


sch_a_6am()
