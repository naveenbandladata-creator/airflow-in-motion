# Episode 44: Upgrade Airflow 2 to 3

Branch: `p4-ep44-upgrade-2-to-3`  
From Airflow 2.11.0 to 3.4.1, a real upgrade of a small database. Everything in the video comes from our real runs (27 Dec 2026).

## Check and repair the dag
```
pip install ruff
ruff check old_dag.py --select AIR3
ruff check old_dag.py --select AIR3 --fix --unsafe-fixes
grep -nE "execution_date|prev_ds|next_ds|yesterday_ds|tomorrow_ds" old_dag.py
```
Ruff repairs 4 things and says "All checks passed!". The last command finds 3 more names, and each one breaks the run. `fixed_dag.py` is our repaired version.

| Old name | In Airflow 3 |
|---|---|
| `execution_date` | `logical_date` |
| `next_ds` | `{{ macros.ds_add(ds, 1) }}` for a daily dag |
| `prev_ds` | `logical_date` minus one day, for a daily dag |

## The lost day
Airflow 2 had made the run for 25 December. After the upgrade, the next run was for 27 December. The 26th got no run, and nothing was red.  
With `AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS=True`, set before the first start of Airflow 3, the next run was for the 26th.

## The order
1. Be on Airflow 2.7 or later.
2. Make a backup and restore it once, to be sure (episode 42).
3. Check and fix the dags, and run them, not only load them.
4. Stop Airflow 2. Install Airflow 3 with the FAB and standard providers, and set
   `AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager`, so your users and roles stay. Keep the same FERNET_KEY.
5. `airflow config lint` lists old settings, then `airflow db migrate`.
6. Start `airflow api-server` (instead of the webserver) and `airflow dag-processor` (its own part now), with the scheduler and the triggerer.

Do it on a copy first and write down how long it takes. Ours took 17.5 seconds for 21 runs. A big database needs longer.
