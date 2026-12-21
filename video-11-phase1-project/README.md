# Episode 11: Airflow Project for Beginners: Real IPL Pipeline + 8 Errors You Will Hit

Video: https://youtu.be/l5MkdZGs2sQ  
Branch: `ep11-phase1-project`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## The Phase 1 pipeline
download (zip check + retries) > count > check > save (upsert) + report, 6 AM India time, email on failure, tested.

## What happened in our runs (20 Dec 2026)
- pytest: `2 passed in 1.94s`
- 4 real runs, all success

## The 8 errors from Phase 1
| Error | Fix | Ep |
|---|---|---|
| `Bind for 0.0.0.0:8080 failed: port is already allocated` | use `"8081:8080"` | 1 |
| your new dag is not in the list | wait: new files are found every 5 minutes | 3 |
| the dag never appears, no error | add the last line that calls the dag | 3 |
| `TypeError: 'XComArg' object is not iterable` | add `@task` to the function | 3 |
| `Task did not run because upstream task(s) failed.` | go left to the first red square | 4 |
| Next Run says 11:30, not 6:00 | give `start_date` your time zone | 5 |
| downloading while the dag is paused | move the code inside a `@task` | 6 |
| the table has 34 rows, not 17 | use an upsert (`ON CONFLICT`) | 7 |
