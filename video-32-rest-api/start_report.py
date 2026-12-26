"""Ep 32. The website starts ipl_report and waits for the end. Usage: python start_report.py 2026-06-01T10:00:00Z"""
import os, sys, time, requests

URL = "http://localhost:8080"
DATE = sys.argv[1] if len(sys.argv) > 1 else "2026-06-01T10:00:00Z"

r = requests.post(f"{URL}/auth/token", json={"username": "website", "password": os.environ["AIRFLOW_PW"]})
r.raise_for_status()
head = {"Authorization": f"Bearer {r.json()['access_token']}"}

r = requests.post(f"{URL}/api/v2/dags/ipl_report/dagRuns", headers=head, json={"logical_date": DATE})
if not r.ok:
    print(r.status_code, r.json()["detail"])
    sys.exit(1)
run_id = r.json()["dag_run_id"]
print("started:", run_id)

while True:
    state = requests.get(f"{URL}/api/v2/dags/ipl_report/dagRuns/{run_id}", headers=head).json()["state"]
    print(state)
    if state in ("success", "failed"):
        break
    time.sleep(5)
