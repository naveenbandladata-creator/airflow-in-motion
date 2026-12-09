# Episode 8: Retries, Clear and backfill (fix a failed run safely)

Needs Episode 7 (`ipl_load` and the `matches` table in the `ipl` database).

## Files
- `tests/retry_backoff_test.py`: a test task that always fails, with `retries=3`, `retry_delay=10s`, `retry_exponential_backoff=True`. Use it to watch retries happen. Do not leave it switched on.
- `dags/ipl_daily_results.py`: runs every day at 08:00 India time and writes one row per day into `daily_results` (that day's IPL results). Each run works on its own **logical date**, and it uses `INSERT ... ON CONFLICT (day) DO UPDATE`, so running a day again is safe.

## What happened in our real runs (Airflow 3.4.0, 2026-12-10)
1. **Retries:** 4 tries, all failed, then the task turned red. Waits between tries were about **18 s, 34 s, 45 s**. They grow, but not exactly 10, 20, 40: Airflow adds jitter and the scheduler checks on its own rhythm.
2. **When retries are not enough:** we changed the `ipl_postgres` connection to a wrong password. `create_table` failed with
   `password authentication failed for user "airflow"`; `load_matches` and `check_data` were `upstream_failed`. Retrying cannot fix that.
   We fixed the connection, then on the run: **Clear, then "Clear only failed tasks"**. All 3 green, `create_table` on try 2.
   The Clear dialog's three options: *Clear existing tasks* (all tasks of the run), *Clear only failed tasks*, *Queue up new tasks* (tasks added since the run).
3. **Dry run first:**
   ```
   airflow backfill create --dag-id ipl_daily_results --from-date 2026-05-24 --to-date 2026-05-31 --dry-run
   ```
   listed only **May 24 to 30** (`proof/dryrun.txt`). The dates mean midnight UTC; our May 31 run is at 08:00 India = 02:30 UTC, after midnight, so it is left out.
   With `--to-date 2026-06-01` it lists May 24 to 31 (`proof/dryrun2.txt`).
4. **Real backfill** (without `--dry-run`): 8 runs, all success, run type *Backfill*. The Backfills tab showed *Missing Runs*, 20 s.
   Results in `proof/daily_results.txt` (May 31: Royal Challengers Bengaluru beat Gujarat Titans in the final).
5. **Run it again:** `--reprocess-behavior completed` re-ran all 8 days; the table still has 8 rows for those dates (`proof/rerun_rows.txt`).

## --reprocess-behavior
- `none` (default): only days with no run yet
- `failed`: missing days, plus days whose run failed
- `completed`: every day, even the ones that worked

Every option runs tasks again, so make every task safe to run twice.

Data: [Cricsheet](https://cricsheet.org), ODC-By licence.
