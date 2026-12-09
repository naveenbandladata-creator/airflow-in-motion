from datetime import datetime
from airflow.sdk import dag, task


@dag(schedule="@daily", start_date=datetime(2026, 12, 4), catchup=True, tags=["ep5-test"])
def sch_c_catchup():
    @task
    def hello():
        print("ran")

    hello()


sch_c_catchup()
