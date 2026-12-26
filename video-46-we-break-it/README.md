# Episode 46: We break it live, four times

Branch: `p4-ep46-we-break-it`  
Airflow 3.4.1 on Docker Compose. Everything here is from our real runs (27 Dec 2026). **Only do this on a test system. Never on your company's Airflow.**

Before you start: make a backup (episode 42) and start the watcher (episode 40).
```
docker compose exec -T postgres pg_dump -U airflow airflow > airflow.sql
```

| What we break | How | What happened | What saved us |
|---|---|---|---|
| The scheduler | `docker compose kill airflow-scheduler` | email after 55 s; a run that was started meanwhile waited in queued | the watcher; after `docker compose start airflow-scheduler` the run went on |
| A worker, in the middle of a step | `docker compose kill airflow-worker` while `two_steps.py` runs | Airflow showed "running" for 303 s | a retry: that step was green after 403 s. The step without a retry failed |
| A bad dag | one letter too much in an import | `pytest tests`: 1 failed | the test of episode 37 (we ran it on our own computer) |
| The database | `drop database airflow` | the watcher reported 4 parts | the backup: healthy after 161 s |

## Restore the database
Stop Airflow first, or it writes while you restore.
```
docker compose stop airflow-apiserver airflow-scheduler airflow-dag-processor airflow-worker airflow-triggerer
docker compose exec -T postgres psql -U airflow postgres -c "create database airflow"
docker compose exec -T postgres psql -U airflow airflow < airflow.sql
docker compose start airflow-apiserver airflow-scheduler airflow-dag-processor airflow-worker airflow-triggerer
```

## The honest part
Our backup was about one hour old. Before: 100 runs. After: 96 runs. Four runs are gone from the history. The cricket data was not touched, it lives in another database.

## Errors clinic 4
| What you see | Fix | Episode |
|---|---|---|
| an old run gives a new number | dags from Git | 37 |
| import error for a helper file | one line in `.airflowignore` | 38 |
| a step waits in queued, then fails | check the queue name | 39 |
| `Could not read served logs` | remote logs | 40 |
| login works, nothing to see | map the group to a role | 41 |
| the setting is ignored | an environment variable wins | 43 |
| `'next_ds' is undefined` | search old names by hand | 44 |
| `helm install --wait` hangs | two `useHelmHooks: false` | 45 |

## Your turn
Break your own test platform in one way that we did not show, and write down how you noticed.
