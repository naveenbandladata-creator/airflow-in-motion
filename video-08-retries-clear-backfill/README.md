# Episode 8: Airflow Clear, Retries and Backfill: Re-Run Only What Failed

Video: https://youtu.be/PFr9a5gQ91M  
Branch: `ep08-retries-clear-backfill`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## Files
- `dags/sales_report.py`: retries=2, 20 s apart. On purpose: while the file `dags/SERVER_DOWN` exists, the download fails on 14 Dec.

## What happened in our runs (20 Dec 2026)
- 14 Dec failed after 3 tries; later steps `upstream_failed`
- Mistake: Clear with Downstream switched off: `Affected Tasks: 1`, the run stays failed
- Clear with Downstream on (the default): `Affected Tasks: 3`, run success
- Backfill 1 to 9 Dec: 9 runs, all success, 56.3 s
