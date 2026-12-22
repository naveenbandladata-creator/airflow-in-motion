from airflow.sdk import BaseHook, dag, task

@dag(schedule=None)
def ep24_mask():
    @task
    def show():
        conn = BaseHook.get_connection("ipl_db")
        print("password:", conn.password)
        print("backwards:", conn.password[::-1])
    show()

ep24_mask()
