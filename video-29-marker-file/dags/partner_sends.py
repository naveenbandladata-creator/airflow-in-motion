"""This dag plays our partner. It sends the 74 real matches of 2026, slowly. The marker file comes last."""
import json, time, zipfile
import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from ipl_common import download_matches

BUCKET = "ipl"


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False,
     params={"send_marker": Param(True, type="boolean")})
def partner_sends():
    @task
    def send(path):
        s3 = S3Hook("ipl_s3")
        if not s3.check_for_bucket(BUCKET):
            s3.create_bucket(BUCKET)
        old = s3.list_keys(BUCKET, prefix="2026/") or []
        if old:
            s3.delete_objects(BUCKET, old)
        z = zipfile.ZipFile(path)
        names = [n for n in z.namelist() if n.endswith(".json")]
        names = [n for n in names if json.loads(z.read(n))["info"]["dates"][0].startswith("2026")]
        for i, name in enumerate(sorted(names), 1):
            s3.load_bytes(z.read(name), f"2026/{name}", BUCKET, replace=True)
            if i == 10:
                print("sent 10 files, now a slow minute")
                time.sleep(60)
        print("sent", len(names), "files")
        if get_current_context()["params"]["send_marker"]:
            s3.load_string("", "2026/_SUCCESS", BUCKET, replace=True)
            print("sent the marker: 2026/_SUCCESS")

    send(download_matches())


partner_sends()
