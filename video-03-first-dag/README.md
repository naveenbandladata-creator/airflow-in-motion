# Episode 3: Your First Airflow DAG: Turn a Python Script into a Dag

Video: https://youtu.be/pIHyg9feT-U  
Branch: `ep03-first-dag`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## Files
- `script/sales_report.py`: Priya's plain Python script (no Airflow). Run it: `python sales_report.py`
- `dags/sales_report.py`: the same script as a dag. Copy it into your `dags/` folder.
- `mistakes/`: the two mistakes from the video

## What happened in our runs (Airflow 3.4.1)
- Plain script: `downloaded 5 rows`, `kept 4 of 5 rows`, `REPORT: total sales = 725`
- A new file in `dags/` was first read after about 3 min 22 s (new files are looked for every 5 minutes)
- Mistake A, no call at the bottom: no error and no dag. Adding the last line fixed it 4 s later.
- Mistake B, no `@task` on `clean_sales`: `TypeError: 'XComArg' object is not iterable`
- Real run: all 3 steps success in 6.51 s, `REPORT: total sales = 725`
