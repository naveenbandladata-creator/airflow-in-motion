# Episode 28: Run dbt from Airflow

Branch: `p3-ep28-dbt-cosmos`  
Airflow 3.4.1, astronomer-cosmos 1.16.1, dbt-core 1.11.17, dbt-postgres 1.11.0. Every output in the video comes from our real runs (26 Dec 2026).

Every dbt model gets its own box in Airflow, so you see at once which one failed.

## Try it
1. Use this `Dockerfile` (it has the lines from episode 26 too), then `docker compose build` and `docker compose up -d`.
2. Copy everything in `dags` to your `dags` folder, with the hidden file `.airflowignore`. It needs `ipl_common.py` from episode 25 and the connection `ipl_db`.
3. Switch on `ipl_tables`. It starts when `ipl_report` has new scores. You can also start it by hand.
4. You should see a group `dbt` with three boxes, and three new tables in the schema `analytics`.

## Break it
In `dags/ipl_dbt/models/top_batters.sql`, write `sum(run)` instead of `sum(runs)`. Start the dag: only `top_batters_run` is red. Fix the file, clear that box. The other two stay on try 1.

`mistakes/one_big_box.py` runs all of dbt in one step. Its retry makes the good tables again.

## Good to know
- Always write the versions. In an earlier lab, an install without versions once gave us a beta of dbt.
- Each box starts dbt again. Our run took 17 s with three boxes and 11 s with one step.
