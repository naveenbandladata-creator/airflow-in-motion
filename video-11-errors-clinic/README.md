# Episode 11: Errors Clinic - 15 real Airflow errors and how we fixed them

Every error below was recreated on Apache Airflow 3.4.0 (official docker compose setup), and every fix was run. The folder link shows where it happened in the series.

| # | The real error | Cause | Fix | Where |
|---|---|---|---|---|
| 1 | `env file /.../.env not found` | docker compose reads a `.env` file and there was none | create `.env` next to `docker-compose.yaml` with `AIRFLOW_UID=50000` (Linux: your `id -u`) | [video 1](../video-01-install) |
| 2 | `Bind for 0.0.0.0:8080 failed: port is already allocated` | another program (for us, an older Airflow) already used port 8080 | `docker compose down` in the old folder, then start again | [video 1](../video-01-install) |
| 3 | `ModuleNotFoundError: No module named 'polars'` | the Airflow image does not include every package | build your own image `FROM apache/airflow:3.4.0` with a `requirements.txt`, set `AIRFLOW_IMAGE_NAME` in `.env`, `docker compose up -d` | tested on 3.4.0 |
| 4 | `The "FERNET_KEY" variable is not set` | no key: connection passwords are stored as plain text | make a key, add `FERNET_KEY` to `.env`, restart, then save each connection again (`rotate-fernet-key` does not encrypt old plain-text values) | [video 9](../video-09-alerts-checks-tests) |
| 5 | `Dag Not Found` right after saving a new dag | Airflow scans for new files every 5 minutes by default | wait, or `airflow dags reserialize`, or the Reparse Dag button | [video 3](../video-03-first-dag) |
| 6 | `ImportError: cannot import name 'taks' from 'airflow.sdk'` | a typo; the whole file fails to load | fix the typo; the Dag Import Errors badge shows the line | [video 3](../video-03-first-dag) |
| 7 | the dag is missing and `list-import-errors` says `No data found` | the dag function was never called (last line missing) | call it at the end of the file | [video 3](../video-03-first-dag) |
| 8 | `CroniterBadCronError: Exactly 5, 6 or 7 columns has to be specified` | a cron needs five parts; one went missing | fix the schedule; a dag test catches it before production | [video 9](../video-09-alerts-checks-tests) |
| 9 | I switched it on and nothing happened | still paused, a start_date in the future, or UTC (`0 6 * * *` is 11:30 in India) | switch it on; check start_date; set a time zone on the dag | [video 5](../video-05-schedules) |
| 10 | `download_zip` success, then `Not a zip file. The site probably sent a web page.` | the website answered with a web page instead of the file | check the file before using it, raise a clear error, let retries try again | [video 6](../video-06-ipl-pipeline-part1) |
| 11 | ``The conn_id `ipl_postgres` isn't defined`` | the dag ran before the connection existed | `airflow connections add ...`, then Clear the failed run | [video 7](../video-07-ipl-pipeline-part2) |
| 12 | `password authentication failed for user "airflow"` | a wrong password; retries cannot fix it | fix the connection, then Clear only failed tasks | [video 8](../video-08-retries-backfills) |
| 13 | `Row count 2486 does not match file count 1243` | a rerun inserted every row again: no primary key | primary key + `INSERT ... ON CONFLICT DO UPDATE` | [video 7](../video-07-ipl-pipeline-part2) |
| 14 | backfill `--to-date 2026-05-31` lists only May 24 to 30 | the dates mean midnight UTC; our 08:00 India run is 02:30 UTC | end one day later (`--to-date 2026-06-01`); always `--dry-run` first | [video 8](../video-08-retries-backfills) |
| 15 | `TypeError: DagBag.__init__() got an unexpected keyword argument 'include_examples'` | the argument is gone in Airflow 3.4; old tutorials still use it | `DagBag(dag_folder=...)`, and read dags with `dagbag.dags["id"]` | [video 9](../video-09-alerts-checks-tests) |

## Three questions for any error
1. Did Airflow even load the file? (import errors, the 5-minute scan, the missing last line)
2. Is it my code, or the outside world? (a typo vs a website, a password, a port)
3. Will trying again fix it? (a website hiccup: yes. a wrong password: never)
