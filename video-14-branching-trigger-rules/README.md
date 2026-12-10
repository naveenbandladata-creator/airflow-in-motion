# Episode 14 (Phase 2, Ep 3): Branching and trigger rules

Every morning: were there IPL matches that day? Yes: load the day. No: skip it. Then notify.
Needs the `matches` table (Episode 7).

## Files
- `dags/ipl_day_branch.py`: `@task.branch`, then `notify` with `trigger_rule="none_failed_min_one_success"` and `alert` with `trigger_rule="one_failed"`. Param `break_load` makes `load_day` fail on purpose.
- `dags/ipl_day_short.py`: `@task.short_circuit(ignore_downstream_trigger_rules=False)`
- `mistakes/`: the versions with the real problems
- `proof/results.txt`: what happened in each real run

## The trap
With the default rule (`all_success`), the task after a branch is **skipped** every time, because one path is always skipped, and skipped is not success. The run still says **success**. Nothing turns red.

## Trigger rules you will use
| Rule | Runs when | Use it for |
|---|---|---|
| `all_success` (default) | every task before succeeded | normal steps |
| `none_failed_min_one_success` | nothing failed and at least one path ran | the task after a branch |
| `one_failed` | at least one task before failed | alerts |
| `all_done` | every task before finished, whatever happened | clean-up |

A short circuit skips everything after it by default, even tasks with their own trigger rule. Set `ignore_downstream_trigger_rules=False` so those rules count again.

Run a real day: trigger with a logical date, for example `2026-05-26T02:30:00Z` (08:00 India time on 26 May).
