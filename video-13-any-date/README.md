# Episode 13: Airflow Templates and the Run Date: Process Any Date with {{ ds }}

Video: https://youtu.be/K7MoVX_RvWU  
Branch: `ep13-any-date`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## What changed
- `count_runs(path, day="{{ ds }}")`: each run reads the matches on its own date (some days have 2), empty list on rest days
- download: a copy younger than 12 hours is reused (one run needed 29 tries to get the zip)

## What happened in our runs (21 Dec 2026)
- Ep 12 dag, backfill 27 to 31 May: 5 green runs, only 31 May in the table
- `datetime.now()`: every run read 21 Dec, `matches that day: 0`, all failed
- `{{ ds }}`: 15 May 1 match (12 batters), 16 May 1 (9), 17 May 2 (31)
- A run with no date (started from the API): `UndefinedError: 'ds' is undefined`
- Re-run 15 to 17 May: 69 rows before, 69 after

## Your turn
Backfill 25 to 31 May: expect 4 green and 3 red (the rest days).
