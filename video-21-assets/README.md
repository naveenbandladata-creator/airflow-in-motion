# Episode 21: Run when the data is ready

Branch: `ep21-assets`  
Airflow 3.4.1 (official docker-compose). Every output in the video comes from our real runs (22 Dec 2026).

`ipl_publish` starts when `data_ready` updates the asset `ipl_batting`.

## Files
- `dags/ipl_report.py`
- `dags/ipl_publish.py`
- `mistakes/publish_at_7.py`
- `mistakes/ds_with_an_asset.py`
