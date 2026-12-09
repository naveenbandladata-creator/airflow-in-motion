from datetime import datetime
from airflow.sdk import dag, task


@dag(schedule="*/2 * * * *", start_date=datetime(2026, 12, 1), catchup=False, tags=["ep5-test"])
def sch_e_every2min():
    @task
    def hello():
        print("ran")

    hello()


sch_e_every2min()
