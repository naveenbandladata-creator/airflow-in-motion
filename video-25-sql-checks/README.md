# Episode 25: Check the data with SQL

Branch: `p3-ep25-sql-checks`  
Airflow 3.4.1 (official docker-compose), common-sql provider 3.2.0. Every output in the video comes from our real runs (22 Dec 2026).

Every step can be green while the table has no new rows. A SQL check asks the table itself.

## What is new
- **Stage, check, publish:** new rows go to a staging table first. Only checked rows are copied to `batting`.
- **Three checks** on the staging table: it has rows, every row has a team, no score is above 200.
- **The 06:00 run reports yesterday.** To report 2026-05-31, use the run date 2026-06-01.
- **Old seasons have their own dag**, `ipl_seasons`. Start it by hand. It does not send the report email.

## Try it
1. Copy the files in `dags` to your `dags` folder. You need the `ipl_db` and email connections from the earlier episodes.
2. Run `ipl_report` with the run date 2026-06-01. It is green.
3. Break the save: in `ipl_common.py`, put a `#` before each line of `PostgresHook("ipl_db").insert_rows(...)` in `save_runs`.
4. Run it again. `check_stage` is red, `batting` does not change and no report is sent.

The mistake from the video: check `table="batting"` instead of the staging table. Old rows always say yes, so that check stays green.

## Remember
- If the match file comes later than 06:00, the run is green and says "No IPL match". These checks do not find that.

## Tests
`tests/test_ipl_report.py` is written for pytest and runs inside the Airflow container. It needs the dags in `/opt/airflow/dags`, and `ipl_json.zip` in `/tmp` (run `ipl_report` once first). Our lab has no pytest, so we ran the six tests with a small script. All six passed.

## Files
- `dags/ipl_common.py`: steps that both dags use, with the check
- `dags/ipl_report.py`: the daily report
- `dags/ipl_seasons.py`: loads all old seasons
- `dags/ipl_publish.py`, `dags/scorer_file.py`: the same as in episode 23
- `tests/test_ipl_report.py`: the tests
- `proof/results.txt`: the real results
