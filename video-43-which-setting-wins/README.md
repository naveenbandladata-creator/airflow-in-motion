# Episode 43: Changed airflow.cfg and nothing happened?

Branch: `p4-ep43-which-setting-wins`  
Airflow 3.4.1 (official docker-compose). Every output in the video comes from our real runs (27 Dec 2026).

## Who wins?
1. environment variables (`docker-compose.yaml`, `.env`)
2. `airflow.cfg`
3. the value built into Airflow

`AIRFLOW__CORE__LOAD_EXAMPLES` means: section `core`, setting `load_examples`. There are two underscores on each side.

## Don't guess, ask
```
docker compose exec airflow-scheduler airflow config get-value core load_examples
docker compose exec airflow-scheduler env | grep LOAD_EXAMPLES
```
Always write a word after `grep`. Without it, you print passwords.

## Remove the example dags
In `docker-compose.yaml`, set `AIRFLOW__CORE__LOAD_EXAMPLES: 'false'`, then `docker compose up -d`.  
`docker compose restart` keeps the old value. It starts the same container again.

## Before you call it production (a short checklist, not in the video)
- a real address with https in front of Airflow (for example nginx), see "Running Airflow behind a reverse proxy" in the official docs
- Postgres on its own server, with a backup you tried (episode 42)
- passwords in a safe (episode 24) and your own `FERNET_KEY`
- company login or at least your own users, not airflow / airflow (episodes 27, 41)
- dags from Git with tests (episode 37), remote logs and a watcher (episode 40)
