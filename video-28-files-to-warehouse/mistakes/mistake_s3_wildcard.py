"""Phase 3, Episode 6 (mistake): wait for *any* json file. The sensor fires at the first file."""
import json
import pendulum
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.sdk import dag, task

BUCKET = "ipl-landing"


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-3"])
def ipl_s3_wildcard():
    wait = S3KeySensor(
        task_id="wait_for_2026",
        aws_conn_id="ipl_s3",
        bucket_name=BUCKET,
        bucket_key="2026/*.json",
        wildcard_match=True,
        deferrable=True,          # waits in the triggerer, not in a worker slot
        poke_interval=30,
        timeout=60 * 60 * 6,
    )

    @task
    def load():
        s3 = S3Hook(aws_conn_id="ipl_s3")
        keys = [k for k in s3.list_keys(bucket_name=BUCKET, prefix="2026/") if k.endswith(".json")]
        rows = []
        for k in keys:
            info = json.loads(s3.read_key(k, bucket_name=BUCKET))["info"]
            rows.append((int(k.split("/")[1].removesuffix(".json")), info["dates"][0], info["teams"][0], info["teams"][1],
                         info["outcome"].get("winner"), info.get("venue")))
        print(f"read {len(keys)} files")

    wait >> load()


ipl_s3_wildcard()
