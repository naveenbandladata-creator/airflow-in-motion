# Episode 42: This year's history is gone (backup and cleaning)

Branch: `p4-ep42-backup-clean`  
Airflow 3.4.1, Postgres 16. Every number in the video comes from our real runs (27 Dec 2026), on a copy of our lab's database.

## The right way
```
# 1. backup: Airflow's history, and our own cricket tables
docker compose exec -T postgres pg_dump -U airflow airflow > airflow.sql
docker compose exec -T postgres pg_dump -U airflow ipl > ipl.sql

# 2. only count (choose your own date)
docker compose exec airflow-scheduler airflow db clean --clean-before-timestamp "2026-12-01" --dry-run

# 3. clean: the same command without --dry-run. Read the numbers of step 2 first
# 4. when you are sure, drop the archived copies
docker compose exec airflow-scheduler airflow db drop-archived
```

## Try your backup
```
docker compose exec postgres createdb -U airflow restore_test
docker compose exec -T postgres psql -U airflow restore_test < ipl.sql
docker compose exec postgres psql -U airflow restore_test -c "select count(*) from batting"
docker compose exec postgres dropdb -U airflow restore_test
```

To bring Airflow back after a real disaster: stop Airflow (not Postgres), make an empty database `airflow`, load `airflow.sql` into it, start Airflow.

## Good to know
- `db clean` keeps the newest run only for some dags. In our test, dags that we had only started by hand lost all their runs.
- The deleted rows go into archive tables in the same database, so it gets bigger first. If you made a mistake, the rows are still there until `drop-archived`.
- Postgres keeps empty space for new rows. `VACUUM FULL` really shrinks the files, but it locks each table while it works.
- Save the `FERNET_KEY` from your `.env` too, in another place than the backup. Make one with
  `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`
