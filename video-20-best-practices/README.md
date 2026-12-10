# Episode 20 (Phase 2, Ep 9): Best practices that keep Airflow fast

## Files
- `mistakes/ipl_seasons_top_level.py`: pandas and a database query at the top of the file. They run every time Airflow reads the file.
- `dags/ipl_seasons_in_task.py`: the fix. The query runs inside a task; mapping makes one copy per season.
- `dags/ipl_pool_demo.py`: 19 heavy queries in a pool with 2 slots. Create the pool first:
  `docker compose exec airflow-scheduler airflow pools set ipl_db 2 "Postgres: at most 2 heavy queries at once"`
- `dags/ipl_timeout_demo.py`: `execution_timeout` stops a task that hangs.
- `proof/results.txt`: every measurement.

## Checklist before you ship a dag
1. Is the top of the file light? (no queries, no API calls, no heavy imports)
2. Does each shared system (database, API) have a pool?
3. Does every task have `execution_timeout`, and every sensor a `timeout`?
4. Can it rerun without doubling the data? (Phase 1, Episode 11)
5. Is the logic in plain functions, with tests? (Episode 19)
