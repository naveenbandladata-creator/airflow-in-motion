# Episode 19: Wait for the file

Branch: `ep19-file-sensor`  
Airflow 3.4.1 (official docker-compose). Every output in the video comes from our real runs (22 Dec 2026).

Setup: mount a folder as `/opt/airflow/incoming`, add connection `fs_default` (type File (path), path `/opt/airflow/incoming`).

## Files
- `dags/ipl_report.py`
- `dags/scorer_file.py`
- `mistakes/no_sensor.py`
- `mistakes/no_timeout.py`
- `mistakes/soft_fail.py`
