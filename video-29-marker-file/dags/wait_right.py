"""The right way: wait for the marker file, which the sender writes last."""
import pendulum
from airflow.sdk import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def wait_right():
    wait_marker = S3KeySensor(
        task_id="wait_marker", aws_conn_id="ipl_s3", bucket_name="ipl",
        bucket_key="2026/_SUCCESS", poke_interval=10, timeout=600, deferrable=True,
    )

    @task
    def count_files():
        keys = S3Hook("ipl_s3").list_keys("ipl", prefix="2026/")
        print("match files here:", len([k for k in keys if k.endswith(".json")]))

    wait_marker >> count_files()


wait_right()
