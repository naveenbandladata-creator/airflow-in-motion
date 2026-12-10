# Episode 18 (Phase 2, Ep 7): Assets - run a dag when its data is ready

No clock: the leaderboard runs when the balls table is updated.

## Files
- `dags/ipl_lib/assets.py`: each asset defined once (`ipl_balls`, `ipl_matches`).
- `dags/ipl_refresh_balls.py`, `dags/ipl_refresh_matches.py`: producers (`outlets=[...]`). `break_it` makes the load fail.
- `dags/ipl_leaderboard.py`: `schedule=[BALLS]`, and prints which asset event started it.
- `dags/ipl_season_summary.py`: `schedule=(MATCHES & BALLS)`: runs only when both were updated. Use `|` for either.
- `mistakes/ipl_leaderboard_typo.py`: `Asset("ipl-balls")`: a different asset. No error, never runs.
- `proof/results.txt`: what happened in each real run.

## Remember
- Only a task that **succeeds** makes an asset event. A failed load starts nothing.
- Asset names must match exactly. Define them once and import them.
