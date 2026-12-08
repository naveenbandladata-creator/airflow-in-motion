# Troubleshooting: Video 1

Everything here was reproduced in our test (Airflow 3.4.0, official compose file). Exact messages are shown so you can search for them.

## 1. `env file ... .env not found` and nothing starts
You skipped step 4. The compose file reads a `.env` file, so Docker Compose stops with an error and exit code 1 if it is missing.
The official page says a missing `AIRFLOW_UID` is only a warning on Mac and Windows, but in our test the missing **file** is what stops it.
Fix: create the file: `echo "AIRFLOW_UID=50000" > .env`

## 2. `Bind for 0.0.0.0:8080 failed: port is already allocated`
Another container (often an older Airflow) already uses port 8080. Full real output: `proof/port_8080_error.txt` (we started a second copy with `docker compose -p second up -d airflow-apiserver`).
Fix: stop the old one (`docker compose down` in its folder), or change the port line in `docker-compose.yaml` from `"8080:8080"` to `"8081:8080"` and open <http://localhost:8081>. (We tested the first fix; we did not run the port change.)

## 3. I open localhost:8080 and see something that is not Airflow
If a plain program (not Docker) holds port 8080, Docker did not raise an error in our test and the page came from the other program (a directory listing).
Fix: stop that program, or use another port as above.

## 4. The login page loads but my own DAG file is not in the list
New DAG files are discovered on a timer. The default is **300 seconds**, so it can take up to 5 minutes.
In our test, `dags/my_first_dag.py` was still missing 18 seconds after copying (121 DAGs in the list) and appeared after **3 min 28 s** (122 DAGs). Screenshots: `proof/13_new_dag_not_yet.png`, `proof/14_new_dag_found.png`.
Fix: wait, or force a rescan: `docker compose exec airflow-dag-processor airflow dags reserialize`

## 5. Containers keep restarting, or the machine freezes
Docker probably has less than the **4 GB** the compose file asks for (it prints a warning during `airflow-init`). Give Docker more memory in its settings.
We could not reproduce this in our test environment, so this item comes from the official docs, not from our own run.
