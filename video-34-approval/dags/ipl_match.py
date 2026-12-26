import json, zipfile
import pendulum
from datetime import timedelta
from airflow.providers.common.messaging.triggers.msg_queue import MessageQueueTrigger
from airflow.sdk import Asset, AssetOrTimeSchedule, AssetWatcher, CronTriggerTimetable, dag, task, task_group
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.hitl import ApprovalOperator
from ipl_common import BATTING, CREATE_SQL, download_matches, save_checked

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

    @task
    def count_runs(path, day):
        z = zipfile.ZipFile(path)
        files = [n for n in z.namelist() if n.endswith(".json")]
        matches = [json.loads(z.read(n)) for n in files]
        todays = [m for m in matches if m["info"]["dates"][0] == day]
        print("match day:", day, "| matches that day:", len(todays))
        runs, teams = {}, {}
        for match in todays:
            print("match:", " vs ".join(match["info"]["teams"]))
            for innings in match["innings"]:
                for over in innings["overs"]:
                    for ball in over["deliveries"]:
                        runs[ball["batter"]] = runs.get(ball["batter"], 0) + ball["runs"]["batter"]
                        teams[ball["batter"]] = innings["team"]
        return {"date": day, "runs": runs, "teams": teams}

    @task.branch
    def has_match(path, day):
        z = zipfile.ZipFile(path)
        files = [n for n in z.namelist() if n.endswith(".json")]
        dates = {json.loads(z.read(n))["info"]["dates"][0] for n in files}
        if day in dates:
            return "match_day.count_runs"
        return "match_day.no_match_today"

    @task
    def no_match_today(day):
        print("No IPL match on", day)

    @task(trigger_rule="none_failed_min_one_success", outlets=[BATTING])
    def data_ready(day, *, outlet_events):
        outlet_events[BATTING].extra = {"day": day}
        print("batting is ready for", day)

    @task
    def top_scores(day):
        top = PostgresHook("ipl_db").get_records(
            "SELECT batter, runs FROM batting WHERE match_date = %s ORDER BY runs DESC LIMIT 5", parameters=(day,))
        return ", ".join(f"{name} {runs}" for name, runs in top)

    @task
    def check_data(result):
        if len(result["runs"]) == 0:
            raise ValueError("No batters found: the match file looks empty")
        return result

    create_table = SQLExecuteQueryOperator(
        task_id="create_table", conn_id="ipl_db", sql=CREATE_SQL
    )
    day = read_event()
    path = download_matches()
    create_table >> path

    @task_group
    def match_day(path):
        counted = count_runs(path, day=day)
        no_match = no_match_today(day=day)
        has_match(path, day=day) >> [counted, no_match]
        ask_priya = ApprovalOperator(
            task_id="ask_priya",
            subject="Publish the report for {{ ti.xcom_pull(task_ids='read_event') }}?",
            body="Top scores: {{ ti.xcom_pull(task_ids='match_day.top_scores') }}",
            response_timeout=timedelta(hours=2),
            defaults="Reject",                    # nobody answers = nothing is published
        )
        save_checked(check_data(counted)) >> top_scores(day=day) >> ask_priya

    ready = data_ready(day=day)
    match_day(path) >> ready

dag_object = ipl_match()

if __name__ == "__main__":
    dag_object.test()
