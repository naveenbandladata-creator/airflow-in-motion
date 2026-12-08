# Video 1: Install Apache Airflow 3 for free (Docker)

Goal: Airflow 3.4.0 running on your computer, and one example DAG run turned green.

## Before you start
- Docker with Docker Compose **v2.14.0 or newer** (`docker compose version` should print a version).
- At least **4 GB of memory** available to Docker (the official docs say ideally 8 GB; on Mac the default is often too low).
- About **3-4 GB of free disk** for the Airflow image (it is about 3.2 GB on disk in our test).
- This uses the official Airflow Docker Compose file. The Airflow docs call it fine for learning and not for production.

## The steps
Run these in an empty folder.

```bash
# 1. make a working folder
mkdir airflow-tutorial && cd airflow-tutorial

# 2. download the official compose file for 3.4.0
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml'

# 3. folders Airflow expects
mkdir -p ./dags ./logs ./plugins ./config

# 4. create the .env file (all systems: do not skip this, see troubleshooting)
echo "AIRFLOW_UID=50000" > .env      # on Linux the docs use: echo -e "AIRFLOW_UID=$(id -u)" > .env

# 5. set up the database and the first user (runs once)
docker compose up airflow-init

# 6. start Airflow
docker compose up -d

# 7. check it
docker compose ps
```

Open <http://localhost:8080> and log in with **airflow / airflow**.

## Stop and clean up
```bash
docker compose down                         # stop, keep your data
docker compose down --volumes --remove-orphans   # stop and delete the data too (official docs command)
```

## Windows note
The Airflow steps are the same because everything runs inside Docker. The terminal commands above are Mac/Linux style. **We have not tested them on Windows.** The official page lists no Windows-specific commands. If a command fails in PowerShell, create the `.env` file and the four folders by hand, and download the compose file with your browser.

## Source
Official page: <https://airflow.apache.org/docs/apache-airflow/3.4.0/howto/docker-compose/index.html>

## Your own first DAG
Copy `dags/my_first_dag.py` into the `dags` folder of your Airflow folder. It can take up to 5 minutes to appear in the list (3 min 28 s in our test). Turn it on and press Trigger; the `say_hello` task prints `Hello from my first DAG` in its log.
