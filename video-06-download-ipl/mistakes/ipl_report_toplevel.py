import json, zipfile
import pendulum, requests
from airflow.sdk import dag, task

URL = "https://cricsheet.org/downloads/ipl_json.zip"

print("DOWNLOADING at", pendulum.now("Asia/Kolkata").format("HH:mm:ss"))
data = requests.get(URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=60).content

@dag(schedule="0 6 * * *", start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False)
def ipl_report():
    @task
    def download_matches():
        r = requests.get(URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=60)
        path = "/tmp/ipl_json.zip"
        with open(path, "wb") as f:
            f.write(r.content)
        print("downloaded", len(r.content), "bytes to", path)
        return path

    @task
    def count_runs(path):
        z = zipfile.ZipFile(path)
        files = [n for n in z.namelist() if n.endswith(".json")]
        print("matches in the file:", len(files))
        latest = max(files, key=lambda n: json.loads(z.read(n))["info"]["dates"][0])
        match = json.loads(z.read(latest))
        print("latest match:", match["info"]["dates"][0], " vs ".join(match["info"]["teams"]))
        runs = {}
        for innings in match["innings"]:
            for over in innings["overs"]:
                for ball in over["deliveries"]:
                    runs[ball["batter"]] = runs.get(ball["batter"], 0) + ball["runs"]["batter"]
        return runs

    @task
    def update_report(runs):
        top = sorted(runs.items(), key=lambda kv: kv[1], reverse=True)[:3]
        for name, r in top:
            print("REPORT:", name, r)

    update_report(count_runs(download_matches()))

ipl_report()
