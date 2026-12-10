# Episode 21 (Phase 2, Ep 10): Project - IPL Platform v2

Replay the IPL 2026 playoffs: drop match files into a folder, and the platform loads them, checks them, ranks the players and crowns the champion.

## Files
- `dags/ipl_lib/platform.py`: the asset, the table definitions and `read_match`.
- `dags/ipl_platform_ingest.py`: deferrable `FileSensor` -> `create_tables` -> `list_files` -> `load_match` (mapped, pool `ipl_db`, safe to rerun) -> `announce` (updates the asset).
- `dags/ipl_platform_standings.py`: runs on the asset. Task group `checks`, `leaders`, a branch (`crown_champion` or `next_match`), `done` with `none_failed_min_one_success`.
- `mistakes/`: the two real bugs we hit first (`proof/bugs.txt`).
- `proof/replay_runs.txt`: all four real runs.

## Try it
1. Needs `ipl_postgres`, `fs_default` (Episode 17) and the pool `ipl_db` (Episode 20).
2. Make the folder: `mkdir -p data/ipl/incoming/platform` (next to `docker-compose.yaml`).
3. Unpause both dags, trigger `ipl_platform_ingest`, then copy Cricsheet files in:
   Qualifier 1 `1535462.json`, Eliminator `1535463.json`, Qualifier 2 `1535464.json`, Final `1535465.json`.

## Your turn
1. Add an alert task with `trigger_rule="one_failed"`.
2. Add a param so you can replay any season.
3. Write a unit test for `read_match` (Episode 19).
4. Run `ipl_platform_ingest` every 30 minutes, with `soft_fail=True` on the sensor.
