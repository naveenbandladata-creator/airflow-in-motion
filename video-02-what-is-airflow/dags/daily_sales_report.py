"""Airflow in Motion, Episode 2: a daily report in three steps.
The 'clean' step fails on its first try on purpose, so you can watch Airflow retry it."""
from datetime import datetime, timedelta
from airflow.sdk import dag, task, get_current_context


@dag(
    schedule="0 6 * * *",            # every day at 06:00 (UTC)
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=20)},
    tags=["airflow-in-motion"],
)
def daily_sales_report():
    @task
    def download_sales():
        sales = [120, 95, 300, None, 210]      # yesterday's sales (one value is missing)
        print("downloaded", len(sales), "rows")
        return sales

    @task
    def clean_sales(sales):
        if get_current_context()["ti"].try_number == 1:
            raise ConnectionError("Sales server did not answer (simulated, first try only)")
        clean = [s for s in sales if s is not None]
        print("kept", len(clean), "of", len(sales), "rows")
        return clean

    @task
    def update_report(clean):
        print("REPORT: total sales =", sum(clean))

    update_report(clean_sales(download_sales()))


daily_sales_report()
