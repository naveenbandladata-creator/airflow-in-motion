import pendulum
from airflow.sdk import dag, task


@dag(schedule="30 6 * * *", start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ep5-test"])
def sch_f_ist():
    @task
    def hello():
        print("ran")

    hello()


sch_f_ist()
