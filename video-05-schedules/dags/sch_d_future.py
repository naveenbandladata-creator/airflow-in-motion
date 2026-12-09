from datetime import datetime
from airflow.sdk import dag, task


@dag(schedule="@daily", start_date=datetime(2027, 1, 1), catchup=False, tags=["ep5-test"])
def sch_d_future():
    @task
    def hello():
        print("ran")

    hello()


sch_d_future()
