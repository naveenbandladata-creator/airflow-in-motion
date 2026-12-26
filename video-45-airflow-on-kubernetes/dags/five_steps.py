import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def five_steps():
    @task
    def work(number):
        import socket
        import time
        print("I am step", number, "in the pod", socket.gethostname())
        time.sleep(5)

    before = None
    for n in range(1, 6):
        step = work.override(task_id=f"step_{n}")(n)
        if before:
            before >> step
        before = step


five_steps()
