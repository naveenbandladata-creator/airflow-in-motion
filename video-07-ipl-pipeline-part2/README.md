# Episode 7: IPL pipeline, part 2 (load into Postgres and check the data)

Needs Episode 6 (`ipl_ingest`) first, so the match files are in `data/ipl/matches`.

## Setup (once, in your Airflow folder)
```
docker compose exec postgres psql -U airflow -c "CREATE DATABASE ipl;"
docker compose exec airflow-scheduler airflow connections add ipl_postgres --conn-uri postgresql://airflow:airflow@postgres:5432/ipl
```
Then copy `dags/ipl_load.py` into `dags/`. It runs at 07:30 India time, 30 minutes after `ipl_ingest`.

Using Airflow's own Postgres container with a separate `ipl` database is fine for learning. In real projects, keep your data in a separate database server.

## What happened in our real runs (Airflow 3.4.0, 2026-12-10)
1. We switched the dag on **before** adding the connection: `create_table` failed with
   `AirflowNotFoundException: The conn_id `ipl_postgres` isn't defined`.
2. We added the connection, then used **Clear** on the failed run: all 3 tasks succeeded (create_table on try 2).
   Log: `loaded 1243 matches`, `rows in table: 1243 | match files: 1243 | matches with no winner: 9`, `data check passed`.
   The 9 matches with no winner are the 9 "no result" matches. 16 ties were decided by a super over; the data stores that winner as `eliminator`.
3. `mistakes/ipl_load_naive.py` (no primary key, plain INSERT), run twice: the second run gave **2,486 rows**, and the data check failed:
   `ValueError: Row count 2486 does not match file count 1243`.
4. `ipl_load` run again: still **1,243** rows (primary key + `INSERT ... ON CONFLICT DO UPDATE`). Safe to run twice (idempotent).

SQL results from our table are in `proof/sql_results.txt` (top player-of-the-match awards, and final winners in this data).

Data: [Cricsheet](https://cricsheet.org), ODC-By licence.
