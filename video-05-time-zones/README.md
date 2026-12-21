# Episode 5: Why Didn't My Airflow Dag Run at 6 AM? Time Zones and UTC

Video: https://youtu.be/MpMeuJnd5gw  
Branch: `ep05-time-zones`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## The problem
Airflow's clock is UTC (`airflow config get-value core default_timezone` printed `utc`). `schedule="0 6 * * *"` ran at 11:30 AM India time.

## Files
- `mistakes/utc_schedule.py`: `0 6 * * *` in UTC
- `dags/fix1_cron_in_utc.py`: fix 1, write the time in UTC: `30 0 * * *`
- `dags/sales_report.py`: fix 2 (used from here on): `start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata")` with `0 6 * * *`

## What happened in our runs (19 Dec 2026)
- Both fixes: stored next run `2026-12-20T00:30:00Z`, shown as 06:00 India time
- Switching the screen's time zone changes only what you see, not when the dag runs
