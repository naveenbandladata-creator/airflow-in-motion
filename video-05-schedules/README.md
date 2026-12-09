# Episode 5: Schedules, why didn't my dag run?

Six real tests on Airflow 3.4.0 (switched on 2026-12-09 22:15 UTC, which is 2026-12-10 03:45 IST). Screenshots in `proof/` are in India time.

| Dag | Schedule | Setup | What really happened |
|---|---|---|---|
| `sch_a_6am` | `0 6 * * *` | start 2026-12-01, catchup off | ran the latest slot (2026-12-09 06:00 UTC) at once; next run 06:00 UTC = **11:30 IST** |
| `sch_b_daily` | `@daily` | start 30 days back, catchup off | ran **once** (latest slot), not 30 times |
| `sch_c_catchup` | `@daily` | start 2026-12-04, **catchup on** | **6 runs** at once (Dec 4 to Dec 9) |
| `sch_d_future` | `@daily` | start 2027-01-01 | **0 runs**; next run 2027-01-01 |
| `sch_e_every2min` | `*/2 * * * *` | | ran by itself every 2 minutes |
| `sch_f_ist` | `30 6 * * *` | start date with `tz="Asia/Kolkata"` | next run **06:30 IST** (01:00 UTC) |

Config values checked (`airflow config get-value ...`):
- `core dags_are_paused_at_creation` = True, so new dags start switched off
- `core default_timezone` = utc
- `scheduler catchup_by_default` = False
- `scheduler create_cron_data_intervals` = False, so a cron schedule runs at the time you wrote

## Why didn't my dag run? Checklist
1. Is the switch on? (new dags start off)
2. Is the start_date in the past?
3. Did you think in your time when Airflow uses UTC? Use `pendulum.datetime(..., tz="Asia/Kolkata")`.
4. Look at "Next Run" on the dag page.

Note: these test dags run often (one every 2 minutes). Switch them off after trying.
