"""Ep 30. Two ways to hand over every ball of one day: the balls, or only the address."""
import json
import pendulum
from airflow.sdk import ObjectStoragePath, Param, dag, get_current_context, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook


def read_balls():
    """Every ball of the 2026 season, one small dict for each ball."""
    s3 = S3Hook("ipl_s3")
    balls = []
    for key in s3.list_keys("ipl", prefix="2026/"):
        if not key.endswith(".json"):
            continue
        match = json.loads(s3.read_key(key, "ipl"))
        for innings in match["innings"]:
            for over in innings["overs"]:
                for ball in over["deliveries"]:
                    balls.append({"date": match["info"]["dates"][0], "team": innings["team"],
                                  "over": over["over"], "batter": ball["batter"],
                                  "bowler": ball["bowler"], "runs": ball["runs"]["batter"]})
    return balls


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def big_return():
    @task
    def collect_balls():
        balls = read_balls()
        print("balls:", len(balls))
        return balls            # the mistake: all of them go to Airflow's database

    @task
    def count_balls(balls):
        print("I got", len(balls), "balls")

    count_balls(collect_balls())


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def small_return():
    @task
    def collect_balls():
        balls = read_balls()
        path = ObjectStoragePath("s3://ipl_s3@ipl/clean/2026.json")
        path.write_text(json.dumps(balls))
        print("balls:", len(balls))
        return str(path)        # only the address

    @task
    def count_balls(address):
        balls = json.loads(ObjectStoragePath(address).read_text())
        print("I got", len(balls), "balls from", address)

    count_balls(collect_balls())


big_return()
small_return()
