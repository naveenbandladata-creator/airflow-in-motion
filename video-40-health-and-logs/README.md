# Episode 40: Airflow died at 2 AM and no alert came

Branch: `p4-ep40-health-and-logs`  
Airflow 3.4.1. Every output in the video comes from our real runs (27 Dec 2026).

## The watcher
1. It uses a test mailbox on port 1025 (service `mailbox` in `lab.yaml` from episode 35, with `ports: ["8025:8025", "1025:1025"]`).
2. On your computer, not in Airflow: `pip install requests`, then `python watch.py`
3. In a second terminal: `docker compose kill airflow-scheduler`
4. You should see an email at http://localhost:8025 within two minutes, and one every minute until you start the scheduler again: `docker compose start airflow-scheduler`

The health page answers with code 200 even when the scheduler is dead. Read the word `status`.  
The page does not show the workers (episode 36). Watch those by looking for steps that stay queued.

## Remote logs
Three lines in `.env`, with the storage and the connection from episode 29. Then `docker compose up -d`:

```
AIRFLOW__LOGGING__REMOTE_LOGGING=True
AIRFLOW__LOGGING__REMOTE_BASE_LOG_FOLDER=s3://ipl/logs
AIRFLOW__LOGGING__REMOTE_LOG_CONN_ID=ipl_s3
```

`ownlogs.yaml` gives the worker its own disk for logs, only for the test. To replace the worker and its disk:
`docker compose rm -sf airflow-worker`, then `docker volume rm <your folder>_own-logs`, then `docker compose up -d airflow-worker`

A log is copied when the step ends. If the worker is killed in the middle, that one log is not copied.
