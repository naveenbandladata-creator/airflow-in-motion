"""Trigger a dag from outside Airflow, wait for it, and read a task's result. Uses only the REST API."""
import sys, time
import requests

BASE = "http://localhost:8080"
USER, PASSWORD = "airflow", "airflow"          # local learning setup only


def token():
    r = requests.post(f"{BASE}/auth/token", json={"username": USER, "password": PASSWORD})
    r.raise_for_status()
    return r.json()["access_token"]


def main(dag_id, task_id):
    h = {"Authorization": f"Bearer {token()}"}
    run = requests.post(f"{BASE}/api/v2/dags/{dag_id}/dagRuns", headers=h,
                        json={"logical_date": None, "conf": {}}).json()       # logical_date is required, None is fine
    run_id = run["dag_run_id"]
    print("triggered", run_id)
    while True:
        state = requests.get(f"{BASE}/api/v2/dags/{dag_id}/dagRuns/{run_id}", headers=h).json()["state"]
        if state in ("success", "failed"):
            break
        time.sleep(5)
    print("run state:", state)
    x = requests.get(f"{BASE}/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/xcomEntries/return_value",
                     headers=h).json()
    print(f"{task_id} returned:", x.get("value"))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
