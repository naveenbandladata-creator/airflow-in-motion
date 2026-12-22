import json, zipfile
import pendulum
from datetime import timedelta
from airflow.sdk import AsyncCallback, DeadlineAlert, DeadlineReference, dag, task, task_group
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from ipl_common import BATTING, CREATE_SQL, download_matches, save_checked

DAY = "{{ macros.ds_add(ds, -1) }}"   # the 06:00 run reports yesterday

@dag(
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2008, 4, 18, tz="Asia/Kolkata"),
    catchup=False,
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
        interval=timedelta(hours=1),
        callback=AsyncCallback(
            SmtpNotifier,
            kwargs=dict(
                to="priya@example.com",
                subject="IPL report is late",
                html_content="Nothing failed yet, but the data is not ready.",
            ),
        ),
    ),
    on_failure_callback=SmtpNotifier(
        to="priya@example.com",
        subject="Airflow: {{ dag.dag_id }} failed",
        html_content="Run {{ run_id }} failed. Open Airflow and check the red step.",
    ),
)
def ipl_report():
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
    def check_data(result):
        if len(result["runs"]) == 0:
            raise ValueError("No batters found: the match file looks empty")
        return result

    create_table = SQLExecuteQueryOperator(
        task_id="create_table", conn_id="ipl_db", sql=CREATE_SQL
    )
    path = download_matches()
    create_table >> path

    @task_group
    def match_day(path):
        counted = count_runs(path, day=DAY)
        no_match = no_match_today(day=DAY)
        has_match(path, day=DAY) >> [counted, no_match]
        save_checked(check_data(counted))

    ready = data_ready(day=DAY)
    match_day(path) >> ready

dag_object = ipl_report()

if __name__ == "__main__":
    dag_object.test()
