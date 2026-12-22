# Episode 20: Wait without blocking

Branch: `ep20-deferrable-pools`  
Airflow 3.4.1 (official docker-compose). Every output in the video comes from our real runs (22 Dec 2026).

Setup: Admin > Pools, add `lab_pool` with 2 slots.

## Files
- `dags/ipl_report.py`
- `dags/scorer_file.py`
- `lab/two_files_deferrable.py`
- `lab/two_files_reschedule.py`
- `mistakes/two_files_block_the_pool.py`
