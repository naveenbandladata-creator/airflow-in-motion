# Priya's script: plain Python, no Airflow.
def download_sales():
    sales = [120, 95, 300, None, 210]   # yesterday's sales (one value is missing)
    print("downloaded", len(sales), "rows")
    return sales

def clean_sales(sales):
    clean = [s for s in sales if s is not None]
    print("kept", len(clean), "of", len(sales), "rows")
    return clean

def update_report(clean):
    print("REPORT: total sales =", sum(clean))

update_report(clean_sales(download_sales()))
