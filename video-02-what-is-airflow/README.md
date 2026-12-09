# Episode 2: What is Airflow, really?

Video: Airflow in Motion, Episode 2 (YouTube playlist "Airflow in Motion").

Airflow in one sentence: you give it the steps, the order and the time. It runs them, retries them, and shows you everything.

| Word | Meaning |
|---|---|
| dag | the whole list of steps, in order |
| task | one step |
| schedule | when it runs |
| run | one time it actually ran |

## Try it yourself
Needs the setup from Episode 1 (`video-01-install`).

1. Copy `dags/daily_sales_report.py` into the `dags` folder of your Airflow folder.
2. Wait up to 5 minutes until `daily_sales_report` shows in the list.
3. Switch it on, click **Trigger**, then **Trigger** again in the box that opens.
4. Watch `clean_sales`: it fails on its first try **on purpose**, turns orange (`up_for_retry`), waits 20 seconds and succeeds on try 2.
5. Open `update_report` and read its log: `REPORT: total sales = 725`.

The real output from our run is in `proof/`.

Note: the schedule is `0 6 * * *` (06:00 UTC). Airflow 3 does not run past dates by default (`catchup=False`), but when you switch a scheduled dag on, it can start the most recent scheduled run right away. We saw this in our test. Schedules get their own episode.
