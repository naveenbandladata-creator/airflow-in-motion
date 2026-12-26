"""IPL platform v3 (Phase 3 project). A message arrives, and the report goes out after Priya says yes."""
import json
import pendulum
from datetime import timedelta
from pathlib import Path
from airflow.sdk import (Asset, AssetOrTimeSchedule, AssetWatcher, CronTriggerTimetable, ObjectStoragePath,
                         dag, task, task_group)
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.common.messaging.triggers.msg_queue import MessageQueueTrigger
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.standard.operators.hitl import ApprovalOperator
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping
from docker.types import Mount
from ipl_common import BATTING, CREATE_SQL, save_checked

LAB = "/home/claude/lab"        # the folder on YOUR computer (run: pwd)
NETWORK = "lab_default"         # the network of your lab (run: docker network ls)
DAY = "{{ ti.xcom_pull(task_ids='read_event') }}"

match_finished = Asset("match_finished", watchers=[AssetWatcher(
    name="kafka_watcher",
    trigger=MessageQueueTrigger(scheme="kafka", topics=["matches"]),
)])


@dag(
    schedule=AssetOrTimeSchedule(                              # a message, or 6 in the morning
        timetable=CronTriggerTimetable("0 6 * * *", timezone="Asia/Kolkata"),
        assets=[match_finished],
    ),
    start_date=pendulum.datetime(2008, 4, 18, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    on_failure_callback=SmtpNotifier(
        to="priya@example.com",
        subject="Airflow: {{ dag.dag_id }} failed",
        html_content="Run {{ run_id }} failed. Open Airflow and check the red step.",
    ),
)
def ipl_match():
    @task
    def read_event(*, dag_run, triggering_asset_events):
        if "day" in (dag_run.conf or {}):          # a script or a person gave the day
            return dag_run.conf["day"]
        if dag_run.logical_date:                   # 6 in the morning: look at yesterday
            return (dag_run.logical_date - timedelta(days=1)).strftime("%Y-%m-%d")
        event = triggering_asset_events[match_finished][-1]      # a message
        return json.loads(event.extra["payload"])["day"]

    wait_marker = S3KeySensor(
        task_id="wait_marker", aws_conn_id="ipl_s3", bucket_name="ipl",
        bucket_key=f"days/{DAY}/_SUCCESS",
        poke_interval=10, timeout=600, deferrable=True,
    )

    @task
    def clean_files(day):
        """Reads the match files of the day, writes one small file, and returns only its address."""
        s3 = S3Hook("ipl_s3")
        keys = [k for k in s3.list_keys("ipl", prefix=f"days/{day}/") or [] if k.endswith(".json")]
        runs, teams = {}, {}
        for key in keys:
            match = json.loads(s3.read_key(key, "ipl"))
            print("match:", " vs ".join(match["info"]["teams"]))
            for innings in match["innings"]:
                for over in innings["overs"]:
                    for ball in over["deliveries"]:
                        who = ball["batter"]
                        runs[who] = runs.get(who, 0) + ball["runs"]["batter"]
                        teams[who] = innings["team"]
        path = ObjectStoragePath(f"s3://ipl_s3@ipl/clean/{day}.json")
        path.write_text(json.dumps({"date": day, "runs": runs, "teams": teams}))
        return {"path": str(path), "matches": len(keys)}

    @task.branch
    def has_match(clean):
        return "match_day.open_file" if clean["matches"] else "match_day.no_match_today"

    @task_group
    def match_day(clean, day):
        @task
        def no_match_today(day):
            print("No IPL match on", day)

        @task
        def open_file(clean):
            return json.loads(ObjectStoragePath(clean["path"]).read_text())

        opened, no_match = open_file(clean), no_match_today(day)
        has_match_step >> [opened, no_match]
        saved = save_checked(opened)

        rank_all_seasons = DockerOperator(
            task_id="rank_all_seasons",
            image="apache/spark:4.0.1",
            command="/opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 "
                    "--packages org.postgresql:postgresql:42.7.4 /jobs/rank.py",
            environment={"DB_USER": "{{ conn.ipl_db.login }}", "DB_PASSWORD": "{{ conn.ipl_db.password }}"},
            network_mode=NETWORK, mount_tmp_dir=False, mem_limit="2g", auto_remove="success",
            mounts=[Mount(source=f"{LAB}/jobs", target="/jobs", type="bind"),
                    Mount(source=f"{LAB}/balls", target="/balls", type="bind")],
        )
        dbt = DbtTaskGroup(
            group_id="dbt",
            project_config=ProjectConfig(Path(__file__).parent / "ipl_dbt"),
            profile_config=ProfileConfig(
                profile_name="ipl", target_name="prod",
                profile_mapping=PostgresUserPasswordProfileMapping(
                    conn_id="ipl_db", profile_args={"schema": "analytics"})),
            execution_config=ExecutionConfig(dbt_executable_path="/opt/airflow/dbt_venv/bin/dbt"),
        )

        @task
        def top_scores(day):
            top = PostgresHook("ipl_db").get_records(
                "SELECT batter, runs FROM batting WHERE match_date = %s ORDER BY runs DESC LIMIT 5",
                parameters=(day,))
            return ", ".join(f"{name} {runs}" for name, runs in top)

        ask_priya = ApprovalOperator(
            task_id="ask_priya",
            subject=f"Publish the report for {DAY}?",
            body="Top scores: {{ ti.xcom_pull(task_ids='match_day.top_scores') }}",
            response_timeout=timedelta(hours=2),
            defaults="Reject",                    # nobody answers = nothing is published
        )
        saved >> [rank_all_seasons, dbt] >> top_scores(day) >> ask_priya

    @task(trigger_rule="none_failed_min_one_success", outlets=[BATTING])
    def data_ready(day, *, outlet_events):
        outlet_events[BATTING].extra = {"day": day}
        print("batting is ready for", day)

    create_table = SQLExecuteQueryOperator(task_id="create_table", conn_id="ipl_db", sql=CREATE_SQL)
    day = read_event()
    clean = clean_files(day)
    [day, create_table] >> wait_marker >> clean
    has_match_step = has_match(clean)
    match_day(clean, day) >> data_ready(day)


ipl_match()
