"""The mistake from Ep 36: slow work at the top of the file. Airflow reads this file again and again.
The fix: move the two lines z = ... and SEASONS = ... into the step."""
import io, json, zipfile
import pendulum
import requests
from airflow.sdk import dag, task

URL = "https://cricsheet.org/downloads/ipl_json.zip"
z = zipfile.ZipFile(io.BytesIO(requests.get(URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=60).content))
SEASONS = sorted({json.loads(z.read(n))["info"]["dates"][0][:4] for n in z.namelist() if n.endswith(".json")})


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def slow_file():
    @task
    def show():
        print(SEASONS)

    show()


slow_file()
