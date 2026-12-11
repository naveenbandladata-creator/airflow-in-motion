"""Phase 3, Episode 6: a partner drops the 2026 match files into a bucket (we play the partner)."""
import pathlib
import time
import pendulum
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import dag, task

BUCKET = "ipl-landing"


@dag(schedule=None, params={"slow": False}, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-3"])
def ipl_partner_drop():
    @task
    def upload_2026(params=None):
        s3 = S3Hook(aws_conn_id="ipl_s3")
        files = sorted(pathlib.Path("/opt/airflow/data/ipl/matches").glob("*.json"))
        n = 0
        for f in files:
            if '"season": "2026"' in f.read_text():
                s3.load_file(str(f), key=f"2026/{f.name}", bucket_name=BUCKET, replace=True)
                n += 1
                if n == 10 and params["slow"]:
                    print("10 files uploaded, the partner takes a break")
                    time.sleep(90)
        s3.load_string("", key="2026/_SUCCESS", bucket_name=BUCKET, replace=True)   # "all files are here"
        print(f"uploaded {n} match files and 2026/_SUCCESS")

    upload_2026()


ipl_partner_drop()
