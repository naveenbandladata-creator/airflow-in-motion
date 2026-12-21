# Episode 14: Airflow Branching and Trigger Rules: Handle Days With No Data

Video: https://youtu.be/BPjzNJozoEs  
Branch: `ep14-rest-day-branch`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## What changed
- `has_match` (`@task.branch`) returns `"count_runs"` or `"no_match_today"`
- `update_report` reads the day's top 3 from the table and follows both roads: `[saved, no_match] >> report`
- `trigger_rule="none_failed_min_one_success"` on `update_report`

## What happened in our runs (21 Dec 2026)
- Default trigger rule: `update_report` skipped on 29 May (match) and 30 May (rest day)
- Fixed: 29 May `REPORT: Shubman Gill 104`, `V Suryavanshi 96`, `B Sai Sudharsan 58`; 30 May `REPORT: 2026-05-30 no match today`

## Your turn
A third road for playoff days: `info` > `event` > `stage` (26 May Qualifier 1, 27 Eliminator, 29 Qualifier 2, 31 Final).
