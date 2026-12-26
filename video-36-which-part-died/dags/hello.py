import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def hello():
    @task
    def say_hello():
        print("hello")

    say_hello()


hello()
