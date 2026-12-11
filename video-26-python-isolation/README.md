# Episode 26 (Phase 3, Ep 4): Python isolation (packages that do not fight with Airflow)

Never `pip install` a task's packages into Airflow. `proof/proof_pip_breaks_airflow.txt`: one install of `sqlalchemy<2` in a throwaway Airflow 3.4.0 container, 4 conflict warnings, then `airflow version` fails with `ImportError: cannot import name 'mapped_column'`.

## Files
- `mistakes/mistake_polars_in_airflow.py`: `import polars` in a plain `@task` -> `ModuleNotFoundError: No module named 'polars'`
- `dags/ipl_isolation.py`: one task reads the 2026 season from the warehouse, then three tasks compute the top five run scorers with:
  1. `@task.virtualenv(requirements=["polars==2.2.0"])`: a new environment every run (uv). It downloaded polars-runtime (49.7 MiB) on every run.
  2. `@task.external_python(python="/opt/airflow/polars_venv/bin/python")`: first run failed with `Python Path '/opt/airflow/polars_venv/bin/python' must exists`. Fixed by building it once in the image (`Dockerfile`).
  3. `@task.docker(image="python:3.12-slim")`: its own container, Python 3.12.16 (Airflow runs 3.13.18). Needs the Docker socket in the worker (see `docker-compose.stack.yaml` in video 23): that is control of Docker on the machine.
- `Dockerfile`: the Phase 3 image, now with `polars_venv`.

## Result (all three, IPL 2026)
| Batter | Runs | Sixes |
|---|---|---|
| V Suryavanshi | 776 | 72 |
| Shubman Gill | 732 | 33 |
| B Sai Sudharsan | 722 | 30 |
| V Kohli | 675 | 25 |
| H Klaasen | 624 | 31 |

Data: [Cricsheet](https://cricsheet.org), ODC-By licence.
