# Episode 16 (Phase 2, Ep 5): Task groups, and one dag starting another

`ipl_season_wrap` checks a season, finds the Orange Cap and Purple Cap, then starts the season report dag from Episode 13.
Needs the `matches` and `deliveries` tables (Episodes 7 and 12) and `ipl_season_report` (Episode 13, copied here).

## Files
- `dags/ipl_season_wrap.py`: two `@task_group`s (`checks`, `awards`) and a `TriggerDagRunOperator` with `conf` and `wait_for_completion=True`.
- `dags/ipl_season_report.py`: the dag it starts.
- `proof/results.txt`: what happened in each real run.

## Remember
- A task group only changes how the graph looks. Task IDs get the group in front: `checks.balls_loaded`. Use that full name when code points to a task.
- `conf` passes the params for the run it starts (it is templated, so `{{ params.season }}` works).
- If the dag you start is **paused**, its run just stays queued, and with `wait_for_completion=True` your task waits. No error. Unpause it.
- A waiting task holds a worker slot the whole time. Episode 17 (deferrable) fixes that.
