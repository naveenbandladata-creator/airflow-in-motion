# Episode 10: Test Airflow Dags Before They Break: dag.test() and pytest

Video: https://youtu.be/A8ixT9ilxXA  
Branch: `ep10-test-dags`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## Commands (inside the worker container)
```bash
docker compose exec airflow-worker python /opt/airflow/dags/ipl_report.py   # dag.test()
docker compose exec airflow-worker python -m pip install pytest
docker compose exec airflow-worker python -m pytest -q /opt/airflow/dags/test_ipl_report.py
```
Copy `tests/test_ipl_report.py` into your `dags/` folder first.

## What happened in our runs (20 Dec 2026)
- `dag.test()`: whole dag in 12.8 s, `Dag run in success state`
- Typo `reslt`: `NameError: name 'reslt' is not defined. Did you mean: 'result'?` in 2.1 s
- `DagBag(include_examples=False)`: `TypeError: ... unexpected keyword argument 'include_examples'` (Airflow 3.4.1)
- Tests: `2 passed in 1.80s`; with the warning-only check: `DID NOT RAISE ValueError`
