"""IPL data pipeline, part 1: download the data every day.
Data: Cricsheet (https://cricsheet.org), ODC-By licence."""
import json
import zipfile
from collections import Counter
from datetime import timedelta
from pathlib import Path

import pendulum
import requests
from airflow.sdk import dag, task

URL = "https://cricsheet.org/downloads/"   # TEST: a web page, not the zip
DATA = Path("/opt/airflow/data/ipl_check_test")   # separate folder: never overwrite the real data


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    default_args={"retries": 0, "retry_delay": timedelta(seconds=30)},
    tags=["ipl", "airflow-in-motion"],
)
def ipl_ingest_check_test():

    @task
    def download_zip():
        (DATA / "raw").mkdir(parents=True, exist_ok=True)
        target = DATA / "raw" / "ipl_json.zip"
        r = requests.get(URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=120)
        r.raise_for_status()
        target.write_bytes(r.content)
        print("downloaded", len(r.content), "bytes")
        return str(target)

    @task
    def check_zip(path):
        if not zipfile.is_zipfile(path):
            raise ValueError("Not a zip file. The site probably sent a web page. Airflow will retry.")
        files = [n for n in zipfile.ZipFile(path).namelist() if n.endswith(".json")]
        print("zip OK,", len(files), "match files")
        return path

    @task
    def extract(path):
        out = DATA / "matches"
        out.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(path) as z:
            names = [n for n in z.namelist() if n.endswith(".json")]
            for n in names:
                z.extract(n, out)
        print("extracted", len(names), "matches to", out)
        return str(out)

    @task
    def summarize(folder):
        seasons = Counter()
        for f in Path(folder).glob("*.json"):
            seasons[str(json.loads(f.read_text())["info"]["season"])] += 1
        for season in sorted(seasons)[-5:]:
            print("season", season, ":", seasons[season], "matches")
        print("total:", sum(seasons.values()), "matches")
        return dict(seasons)

    summarize(extract(check_zip(download_zip())))


ipl_ingest_check_test()
