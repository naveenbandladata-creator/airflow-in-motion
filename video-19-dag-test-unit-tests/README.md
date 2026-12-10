# Episode 19 (Phase 2, Ep 8): Debugging with dag.test() and unit tests

The Purple Cap race for a season, with two real bugs: one crashes, one quietly gives a wrong number.

## Files
- `dags/ipl_top_bowlers.py`: ends with `dag.test(...)` under `if __name__ == "__main__":`.
- `dags/ipl_lib/bowling.py`: the counting logic, in plain Python (no Airflow inside).
- `tests/test_bowling.py`: unit tests for that logic.
- `mistakes/`: the two buggy versions.
- `proof/`: the real outputs and timings.

## Run it
```
docker compose exec airflow-scheduler python dags/ipl_top_bowlers.py      # dag.test()
cd video-19-dag-test-unit-tests/dags && python -m pytest ../tests -q      # needs only pytest
```

## What we measured
| Way | Time (ours) | Good for |
|---|---|---|
| unit test | 0.02 s | logic: numbers, rules, parsing |
| a normal run | 4-6 s | does it work inside Airflow? |
| `dag.test()` | 31-34 s | stepping through the whole dag in one process |

`dag.test()` was the slowest here because it first loads every dag file in the folder. A wrong number with no error is only caught by checking against a known answer, which is what the unit test does.
