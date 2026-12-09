# Episode 9: Alerts, data checks and tests

Needs Episode 7 (the `matches` table in the `ipl` database and the `ipl_postgres` connection).

## Files
- `dags/ipl_quality.py`: data checks with Airflow's ready-made SQL check operators, plus a failure alert. Runs at 07:45 India time, after `ipl_load`.
- `dags/ipl_ingest.py`, `ipl_load.py`, `ipl_daily_results.py`: the pipeline from Episodes 6 to 8, so the tests have real dags to load.
- `tests/test_dags.py`: pytest tests that load every dag file.
- `mistakes/ipl_quality_broken_cron.py`: the broken schedule from the video (`"45 7 * *"`, one part missing).
- `../.github/workflows/test-dags.yml`: GitHub Actions runs the tests on every push.

## Data checks (no SQL to write)
- `SQLColumnCheckOperator`: `match_id` never empty and never repeated; `match_date`, `team1`, `team2` never empty.
- `SQLTableCheckOperator`: your own rules as true or false SQL. Ours: `winner IS NULL OR winner IN (team1, team2)` and `COUNT(*) >= 1000`.

## What happened in our real runs (Airflow 3.4.0, 2026-12-10)
1. First run on the real data: both checks green.
2. We added one bad row (Team A vs Team B, winner Team C). Postgres accepted it without an error.
   `check_columns` stayed green; `check_rules` failed: `Results: [('winner_is_a_team', 0), ('has_matches', 1)]`.
3. The `on_failure_callback` wrote the alert to `data/alerts.log` (`proof/alerts_log.txt`). At work, send it to Slack, Teams or email instead; we wrote to a file so you can try it with nothing to set up.
4. We deleted the row and used **Clear only failed tasks**: green, `check_rules` on try 2.

## Tests
Install Airflow 3.4.0 and pytest in a separate Python environment (not inside the Airflow containers):
```
python -m venv venv && . venv/bin/activate
pip install "apache-airflow==3.4.0" apache-airflow-providers-postgres pytest --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt
pytest video-09-alerts-checks-tests/tests -v
```
Two real surprises:
- `DagBag(..., include_examples=False)`, which many tutorials use, fails in Airflow 3.4.0: `TypeError: DagBag.__init__() got an unexpected keyword argument 'include_examples'`. Drop the argument.
- `dagbag.get_dag("ipl_load")` reads from the Airflow database, which a test does not have (`sqlalchemy.exc.OperationalError`). Use `dagbag.dags["ipl_load"]`.

Result: 4 passed (`proof/pytest_green.txt`). With the broken cron: 2 failed, `CroniterBadCronError: Exactly 5, 6 or 7 columns has to be specified for iterator expression.` (`proof/pytest_red.txt`).

On GitHub Actions: green on the good code, red on the broken push (the `ci-test` branch keeps that broken commit). `proof/ci_green.txt`, `proof/ci_red.txt`.

## Security: set a Fernet key
With the official docker compose file and no `FERNET_KEY`, every command warns `The "FERNET_KEY" variable is not set` and Airflow stores connection passwords **unencrypted**.
1. Make a key:
   `docker compose exec airflow-scheduler python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`
2. Add `FERNET_KEY=<your key>` to the environment file (`.env`) next to `docker-compose.yaml`, then `docker compose up -d`. Never commit that file.
3. `airflow rotate-fernet-key` did **not** encrypt our existing connection: it only re-encrypts values that are already encrypted.
4. Save the connection again (`airflow connections delete ipl_postgres`, then `airflow connections add ...`): `is_encrypted` became `t` (`proof/encrypted.txt`). The pipeline still ran green.

Keep the key safe: if you lose it, Airflow cannot read the encrypted connections any more.
