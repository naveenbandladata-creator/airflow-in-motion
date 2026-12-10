"""Phase 2, Episode 6: wait for a match file, then load it."""
import json
import pendulum
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import Param, dag, task

INCOMING = "/opt/airflow/data/ipl/incoming"


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"],
     params={"file": Param("final.json", type="string")})
def ipl_wait_for_match():
    wait = FileSensor(
        task_id="wait_for_file",
        filepath=INCOMING + "/{{ params.file }}",
        poke_interval=10,
        timeout=600,
    )

    @task
    def read_match(file):
        m = json.load(open(f"{INCOMING}/{file}"))
        balls = sum(len(o["deliveries"]) for inn in m["innings"] for o in inn["overs"])
        info = m["info"]
        print(f"{info['dates'][0]}: {' vs '.join(info['teams'])}, {balls} balls, winner {info['outcome'].get('winner')}")

    wait >> read_match("{{ params.file }}")


ipl_wait_for_match()
