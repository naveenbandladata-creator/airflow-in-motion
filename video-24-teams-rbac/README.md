# Episode 24 (Phase 3, Ep 2): Airflow for teams (roles and per-dag access)

Auth manager: FAB (turned on by the official compose file). Users in the video: `asha` (Viewer) and `ravi` (custom role `IPL Stats`). The demo passwords are for a local learning setup only.

```
airflow users create -u asha -r Viewer ...
airflow roles create "IPL Stats"
airflow users create -u ravi -r "IPL Stats" ...
# the dags list page also reads these, or it shows 403:
airflow roles add-perms "IPL Stats" -r "Task Instances" -a can_read
airflow roles add-perms "IPL Stats" -r "HITL Detail" -a can_read
airflow roles add-perms "IPL Stats" -r "DAG Runs" -a can_read
```

## Files
- `dags/ipl_leaderboard.py`, `dags/ipl_top_bowlers.py`: `access_control={"IPL Stats": {"DAGs": {"can_read", "can_edit"}, "DAG Runs": {"can_read", "can_create"}}}`
- `mistakes/mistake_ac_task_instances.py`: "Task Instances" inside `access_control`. The dag does not save: `DagAccessControlValidationError`. Per dag, only `DAGs` and `DAG Runs` are allowed.
- `scripts/check_access.py`: logs in as each user through the REST API and tries to list and trigger dags.

## What we saw (real)
- asha: lists all 164 dags (example dags are loaded); trigger: 403. The UI: "Access Denied".
- ravi, empty role: 403 on everything.
- ravi, after access_control + the three read permissions: sees 2 dags, triggers `ipl_top_bowlers` (the run records "Ravi Stats" as the triggering user); `ipl_season_report`: 403.
