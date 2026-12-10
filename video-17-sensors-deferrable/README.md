# Episode 17 (Phase 2, Ep 6): Sensors and deferrable tasks

A sensor is a task that waits for something: here, a match file landing in a folder.

## Files
- `dags/ipl_wait_for_match.py`: `FileSensor` waits for `data/ipl/incoming/<file>`, then `read_match` reads it.
- `dags/ipl_wait_many_poke.py`: 20 sensors in the default (poke) mode. Each holds a worker slot while it waits.
- `dags/ipl_wait_many_deferrable.py`: the same 20 with `deferrable=True`. The triggerer waits instead.
- `dags/ipl_wait_timeout.py`: `timeout=30` fails; `soft_fail=True` skips.
- `proof/results.txt`: what happened in each real run.

## Before you run
`FileSensor` needs the `fs_default` connection:
```
airflow connections add fs_default --conn-type fs --conn-extra '{"path": "/"}'
```
(inside Docker: `docker compose exec airflow-scheduler airflow connections add ...`)

## Remember
- Default `poke_interval` is 60 s and the default timeout is **7 days**. Always set a timeout.
- A waiting sensor in poke mode holds a worker slot. Enough of them, and other dags queue.
- `deferrable=True` hands the waiting to the triggerer (it runs in the official Docker Compose setup).
