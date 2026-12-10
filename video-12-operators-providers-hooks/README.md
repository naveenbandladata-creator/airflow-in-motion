# Episode 12 (Phase 2, Ep 1): Operators, providers and hooks

Load every IPL ball (Cricsheet ball-by-ball data, 295,732 balls) into Postgres, using all three building blocks.
Super overs (175 balls) are kept and marked in a `super_over` column; the run totals leave them out, like official batting records.
Needs the Phase 1 setup: the match files in `data/ipl/matches` (Episode 6) and the `ipl_postgres` connection (Episode 7).

| Word | What it is | In our dag |
|---|---|---|
| Operator | a ready-made task: you fill in the settings | `BashOperator` (count_files), `SQLExecuteQueryOperator` (create_table, top_scorers) |
| Provider | a package of operators and hooks for one tool | `standard`, `common.sql`, `postgres` (30 providers in the official image) |
| Hook | a ready-made connection for your own code | `PostgresHook` in `load_balls` |

## Files
- `dags/ipl_deliveries.py`: count_files, create_table, load_balls (COPY), top_scorers
- `dags/ipl_deliveries_slow.py`: the same load two slower ways, to compare the time
- `dags/ipl_lib/balls.py`: shared code. No dag in it, so Airflow skips the file and every dag can import it. Copy the whole `ipl_lib` folder into your `dags` folder.
- `mistakes/`: the three real errors from the video
- `proof/results.txt`: the real timings and results

## Import paths in Airflow 3.4
| Old (Airflow 2 tutorials) | Use now |
|---|---|
| `airflow.operators.bash.BashOperator` (works, deprecation warning) | `airflow.providers.standard.operators.bash.BashOperator` |
| `airflow.operators.python.PythonOperator` (works, deprecation warning) | `airflow.providers.standard.operators.python.PythonOperator` |
| `airflow.providers.postgres.operators.postgres.PostgresOperator` (ModuleNotFoundError) | `airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator` |
| `cursor.copy_expert(...)` (psycopg 2) | `with cursor.copy("COPY ... FROM STDIN") as copy: copy.write(...)` (psycopg 3) |

Data: [Cricsheet](https://cricsheet.org), ODC-By licence.
