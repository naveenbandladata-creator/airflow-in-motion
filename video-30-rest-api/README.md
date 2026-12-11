# Episode 30 (Phase 3, Ep 8): The REST API (run and read Airflow from outside)

`pip install requests`, then:
- `scripts/run_and_wait.py DAG_ID TASK_ID`: gets a token, triggers the dag, waits, prints the task's return value.
- `scripts/failed_today.py`: failed runs since midnight UTC, across every dag (`~`).

The user and password in the scripts are the local learning setup. For automation, create its own user with a small role (video 24) and read the password from an environment variable.

## What we saw (real, Airflow 3.4.0)
- `curl -u airflow:airflow .../api/v2/dags` -> `401 {"detail":"Not authenticated"}`
- `/api/v1/dags` -> `404 /api/v1 has been removed in Airflow 3, please use its upgraded version /api/v2 instead.`
- `POST /auth/token` -> `access_token`, then `Authorization: Bearer <token>`
- `POST /api/v2/dags/ipl_warehouse_check/dagRuns {"dag_run_id": "api_no_ld"}` -> `422 ... "loc":["body","logical_date"],"msg":"Field required"`. Send `"logical_date": null`.
- `run_and_wait.py ipl_isolation top_scorers_external`: success in 16 s. The task returned tuples, which came back as `{'__data__': [...], '__classname__': 'builtins.tuple', ...}`. A task that returned lists came back plain. Return lists and dicts.
- `failed_today.py`: 11 failed runs today (all from making Phase 3).
