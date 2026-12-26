import pendulum
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

SQL = """SELECT sum(runs) FROM batting
         WHERE match_date BETWEEN '2026-05-24' AND '2026-05-31'
         AND runs >= 10"""


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def weekly_report():
    @task
    def count():
        runs = PostgresHook("ipl_db").get_first(SQL)[0]
        print("runs of the week:", runs)

    count()


weekly_report()
