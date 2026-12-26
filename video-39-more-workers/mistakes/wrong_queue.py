import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def wrong_queue():
    @task(queue="haevy")            # a typo. Nobody listens to this queue
    def big_step():
        print("done")

    big_step()


wrong_queue()
