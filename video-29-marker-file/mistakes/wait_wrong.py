"""The mistake from Ep 29: happy with the first file."""
import pendulum
from airflow.sdk import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def wait_wrong():
    wait_files = S3KeySensor(
        task_id="wait_files", aws_conn_id="ipl_s3", bucket_name="ipl",
        bucket_key="2026/*.json", wildcard_match=True, poke_interval=5, timeout=600,
    )

    @task
    def count_files():
        keys = S3Hook("ipl_s3").list_keys("ipl", prefix="2026/")
        print("match files here:", len([k for k in keys if k.endswith(".json")]))

    wait_files >> count_files()


wait_wrong()
