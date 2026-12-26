"""This dag plays our partner. It sends the match files of one day, then the marker, then the message."""
import json, zipfile
import pendulum
from airflow.sdk import Param, dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.apache.kafka.operators.produce import ProduceToTopicOperator
from ipl_common import download_matches


def message(day):
    yield None, json.dumps({"day": day})


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False, params={
    "day": Param("2026-05-31", type="string"),
    "send_marker": Param(True, type="boolean"),
    "bad_score": Param(False, type="boolean", description="for the test: one ball with 400 runs"),
})
def partner_day():
    @task
    def send_files(path, params=None):
        day, s3 = params["day"], S3Hook("ipl_s3")
        if not s3.check_for_bucket("ipl"):
            s3.create_bucket("ipl")
        old = s3.list_keys("ipl", prefix=f"days/{day}/") or []
        if old:
            s3.delete_objects("ipl", old)
        z, sent = zipfile.ZipFile(path), 0
        for name in z.namelist():
            if not name.endswith(".json"):
                continue
            match = json.loads(z.read(name))
            if match["info"]["dates"][0] == day:
                if params["bad_score"]:
                    match["innings"][0]["overs"][0]["deliveries"][0]["runs"]["batter"] = 400
                s3.load_string(json.dumps(match), f"days/{day}/{name}", "ipl", replace=True)
                sent += 1
        if params["send_marker"]:
            s3.load_string("", f"days/{day}/_SUCCESS", "ipl", replace=True)
        print("sent", sent, "files for", day, "| marker:", params["send_marker"])

    send_message = ProduceToTopicOperator(
        task_id="send_message", kafka_config_id="kafka_default", topic="matches",
        producer_function=message, producer_function_args=["{{ params.day }}"],
    )
    send_files(download_matches()) >> send_message


partner_day()
