# Episode 25 (Phase 3, Ep 3): Data quality checks before anyone sees the numbers

Warehouse: the `ipl` Postgres database from Phase 2 (1,243 matches, 295,732 balls). Connection `ipl_warehouse` (from Vault, Episode 23).

## Files
- `mistakes/ipl_quality_naive.py`: two checks that sound right and fail on correct data:
  - winner `null_check` -> `Check Values: {'equal_to': 0, 'result': 9, 'success': False}`. All 9 matches are "no result" (washed out) in the Cricsheet files.
  - runs in (0,1,2,3,4,6) -> failed: 74 balls with 5 runs. Real.
- `dags/ipl_quality.py`: a task group of checks, then `publish` with `outlets=[Asset("ipl_balls_checked")]`
  - `SQLColumnCheckOperator`: match_id null/unique; runs_batter 0 to 6; over_no 0 to 19
  - `SQLTableCheckOperator`: at least 1,243 matches; a winner, if any, is team1 or team2; one row per ball
  - `SQLCheckOperator`: every ball belongs to a match

## What we saw (real)
- Clean run: all checks passed, publish ran.
- A duplicate ball INSERT: `duplicate key value violates unique constraint "deliveries_pkey"`. The strongest check is a constraint.
- One ball set to `runs_batter = 9` on purpose: `checks.ball_columns` failed with `('runs_batter', 'max', 9)`, `publish` was upstream_failed, the asset got no new event. Then we put the value back (max 6 verified).

Data: [Cricsheet](https://cricsheet.org), ODC-By licence.
