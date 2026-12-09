from datetime import datetime
from airflow.sdk import dag, task


@dag(schedule="@daily", start_date=datetime(2026, 11, 9), catchup=False, tags=["ep5-test"])
def sch_b_daily():
    @task
    def hello():
        print("ran")

    hello()


sch_b_daily()
