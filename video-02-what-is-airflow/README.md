# Episode 2: What Is Apache Airflow? Explained with One Morning Routine

Video: https://youtu.be/Rpd_1mflaWE  
Branch: `ep02-what-is-airflow`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## Files
- `dags/daily_sales_report.py`: the morning routine as a dag (download, clean, report). `clean_sales` fails on its first try on purpose, then retries.

## What happened in our run (Airflow 3.4.1)
- `download_sales`: `downloaded 5 rows`
- `clean_sales` try 1 failed: `Sales server did not answer (simulated, first try only)`; try 2: `kept 4 of 5 rows`
- `update_report`: `REPORT: total sales = 725` (run took 26.1 s)
