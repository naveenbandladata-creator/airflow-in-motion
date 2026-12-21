# Episode 1: Install Apache Airflow 3 with Docker, Step by Step

Video: https://youtu.be/vBHbk0Dxnd8  
Branch: `ep01-install`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## Commands (from the video)
```bash
mkdir airflow && cd airflow
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.4.1/docker-compose.yaml'
mkdir -p ./dags ./logs ./plugins ./config
echo -e "AIRFLOW_UID=$(id -u)" > .env
docker compose up airflow-init
docker compose up -d
docker compose ps
```
Open http://localhost:8080 and sign in with `airflow` / `airflow`.

## What happened in our run (15 Dec 2026, Linux, Docker 29.1, Airflow 3.4.1)
- `docker compose up airflow-init`: `User "airflow" created with role "Admin"`, `airflow-init-1 exited with code 0` (44 s)
- `docker compose up -d`: 85.5 s, `docker compose ps` showed 7 services `(healthy)`
- 124 example dags listed; `example_simplest_dag` switched on and triggered: success

## The common error
`Bind for 0.0.0.0:8080 failed: port is already allocated` (something else uses port 8080).
Fix: in `docker-compose.yaml` change `"8080:8080"` to `"8081:8080"`, run `docker compose up -d` again, open http://localhost:8081.

Docker needs at least 4 GB of memory (official guide). This setup is for learning, not for production.
