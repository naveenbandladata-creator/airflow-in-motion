import os
from datetime import timedelta
import pendulum
from airflow.sdk import dag, task

@dag(schedule="0 6 * * *", start_date=pendulum.datetime(2026, 12, 10, tz="Asia/Kolkata"), catchup=True)
def sales_report():
    @task(retries=2, retry_delay=timedelta(seconds=20))
    def download_sales(logical_date=None):
        # on purpose: while this file exists, the sales server is "down" on 14 Dec
        if logical_date.day == 14 and os.path.exists("/opt/airflow/dags/SERVER_DOWN"):
            raise ConnectionError("Sales server did not answer")
        sales = [120, 95, 300, None, 210]
        print("downloaded", len(sales), "rows")
        return sales

    @task
    def clean_sales(sales):
        clean = [s for s in sales if s is not None]
        print("kept", len(clean), "of", len(sales), "rows")
        return clean

    @task
    def update_report(clean):
        print("REPORT: total sales =", sum(clean))

    update_report(clean_sales(download_sales()))

sales_report()
