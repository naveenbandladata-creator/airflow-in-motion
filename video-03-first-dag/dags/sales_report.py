from datetime import datetime
from airflow.sdk import dag, task


@dag(schedule="0 6 * * *", start_date=datetime(2026, 12, 1), catchup=False)
def sales_report():
    print("Airflow is READING this file")

    @task
    def download_sales():
        print("download_sales is RUNNING")
        sales = [120, 95, 300, None, 210]   # yesterday's sales (one value is missing)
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
