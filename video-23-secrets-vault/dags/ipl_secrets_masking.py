"""Phase 3, Episode 1: which secrets does Airflow hide in task logs? Two variables, same value, different names."""
import pendulum
from airflow.sdk import BaseHook, Variable, dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-3"])
def ipl_secrets_masking():
    @task
    def show():
        print("ipl_warehouse_pass     =", Variable.get("ipl_warehouse_pass"))
        print("ipl_warehouse_password =", Variable.get("ipl_warehouse_password"))
        conn = BaseHook.get_connection("ipl_postgres")
        print("ipl_postgres password  =", conn.password)

    show()


ipl_secrets_masking()
