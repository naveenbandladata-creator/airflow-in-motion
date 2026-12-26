"""The mistake from Ep 31: heavy work inside the worker. Three steps read every match at the same time."""
import glob, json
import pendulum
from airflow.sdk import dag, task


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def heavy_step():
    @task
    def rank_in_python(what):
        matches = []
        for i, name in enumerate(sorted(glob.glob("/opt/airflow/balls/*.json")), 1):
            matches.append(json.load(open(name)))      # keep every match in memory
            if i % 200 == 0:
                print(what, "matches in memory:", i, flush=True)

    rank_in_python.expand(what=["runs", "wickets", "catches"])


heavy_step()
