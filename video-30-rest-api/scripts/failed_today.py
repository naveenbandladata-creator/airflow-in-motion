"""Which dags failed today? One call across every dag (~ means all)."""
import collections, datetime
import requests

BASE = "http://localhost:8080"
tok = requests.post(f"{BASE}/auth/token", json={"username": "airflow", "password": "airflow"}).json()["access_token"]
since = datetime.datetime.now(datetime.timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).isoformat()
runs = requests.get(f"{BASE}/api/v2/dags/~/dagRuns", headers={"Authorization": f"Bearer {tok}"},
                    params={"state": "failed", "start_date_gte": since, "limit": 100}).json()
print(f"failed runs since {since[:10]} (UTC): {runs['total_entries']}")
for dag, n in collections.Counter(r["dag_id"] for r in runs["dag_runs"]).most_common():
    print(f"  {dag:<28}{n}")
