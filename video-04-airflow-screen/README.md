# Episode 4: Airflow UI Explained: Find Any Error in 4 Clicks

Video: https://youtu.be/R93b3xSNGSA  
Branch: `ep04-airflow-screen`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## Files
- `dags/sales_report.py`: the Ep 3 dag with `catchup` from 10 Dec and `retries=2`. On purpose, the download fails on the 14th.

## The 4 clicks
Dag list, then the red square, then Logs, then the error line.

## What happened in our run (17 Dec 2026)
- Runs 10 to 16 Dec: all success except 14 Dec (`download_sales` failed after 3 tries)
- Error line: `raise ConnectionError("Sales server did not answer")`
- `update_report` log: `Task did not run because upstream task(s) failed.`
