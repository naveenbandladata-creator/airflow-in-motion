# Episode 7: Save Airflow Results to Postgres: Connections and Upsert

Video: https://youtu.be/nJ11ifrkDGo  
Branch: `ep07-save-to-postgres`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## Setup (lab Postgres from the official docker-compose)
```bash
docker compose exec postgres psql -U airflow -c "CREATE DATABASE ipl;"
docker compose exec postgres psql -U airflow -d ipl -c "CREATE TABLE batting (match_date date, batter text, runs int, PRIMARY KEY (match_date, batter));"
```
Connection in Admin > Connections: id `ipl_db`, type postgres, host `postgres`, port 5432, database `ipl`, login/password `airflow` (lab only).

## What happened in our runs (20 Dec 2026)
- Plain INSERT: 17 rows after 1 run, 34 after 2 runs (V Kohli 75 twice)
- Adding the key with duplicates: `ERROR: could not create unique index "batting_pkey"`
- Upsert (`ON CONFLICT ... DO UPDATE`): 3 runs, still 17 rows
