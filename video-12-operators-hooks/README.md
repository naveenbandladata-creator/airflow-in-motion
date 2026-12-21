# Episode 12: Airflow Operators vs Hooks: Let the Dag Create the Table

Video: https://youtu.be/wCMWAjQ1NQY  
Branch: `ep12-operators-hooks`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## What changed
- `create_table` step: `SQLExecuteQueryOperator(task_id="create_table", conn_id="ipl_db", sql=CREATE_SQL)` with `CREATE TABLE IF NOT EXISTS`
- wired with `create_table >> path`
- download retries 2 > 8 (15 s apart): Cricsheet sent a web page instead of the zip 7 times in 8 from our lab

## What happened in our runs (21 Dec 2026)
- Ep 11 dag on a fresh database: `relation "batting" does not exist`
- Without `IF NOT EXISTS`: run 1 success, run 2 `relation "batting" already exists`
- With it: both runs success
