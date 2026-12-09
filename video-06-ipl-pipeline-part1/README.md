# Episode 6: A real IPL pipeline, part 1 (download the data every day)

Data: [Cricsheet](https://cricsheet.org) IPL matches (`ipl_json.zip`, about 5 MB, 1,243 matches when we tested), ODC-By licence. Credit Cricsheet when you use it.

## Setup (once)
1. In your Airflow folder from Episode 1: `mkdir data`
2. In `docker-compose.yaml`, in the `volumes:` list near the top (under `x-airflow-common`), add:
   ```
       - ${AIRFLOW_PROJ_DIR:-.}/data:/opt/airflow/data
   ```
3. `docker compose up -d`. The containers are recreated, and `airflow-init` runs `chown -R 50000:0 /opt/airflow/` again, so Airflow can write to the new folder (no permission error in our test, on Linux).
4. Copy `dags/ipl_ingest.py` into `dags/`.

## What our real run did (Airflow 3.4.0, 2026-12-10)
Switching the dag on ran the latest 07:00 IST slot at once (see Episode 5). All 4 tasks succeeded in 9 s:
- `download_zip`: downloaded 5,214,168 bytes
- `check_zip`: zip OK, 1,243 match files
- `extract`: extracted 1,243 matches to /opt/airflow/data/ipl/matches
- `summarize`: seasons 2022 to 2026: 74, 74, 71, 74, 74 matches; total 1,243

## The check test (`tests/ipl_ingest_check_test.py`)
The same dag pointed at a Cricsheet web page instead of the zip: `download_zip` **succeeded** (306,246 bytes of HTML), `check_zip` **failed** (`ValueError: Not a zip file...`), and `extract` / `summarize` were `upstream_failed`.

## Lesson we learned while testing
Our first version of the test dag wrote to the same file as the real dag, so the web page **replaced the good zip** (300K instead of 5.0M). The test file now uses its own folder. A stronger design for production: download to a temporary file, check it, and only then replace the old file. This comes up again in the retries episode.

Note: our cloud test machine needed an extra certificate setting for HTTPS that a normal computer does not need; it is not part of these steps.
