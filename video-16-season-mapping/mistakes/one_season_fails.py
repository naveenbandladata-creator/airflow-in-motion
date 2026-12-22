import json, os, time, zipfile
import pendulum, requests
from datetime import timedelta
from airflow.sdk import Param, Variable, dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CREATE_SQL = [
    """CREATE TABLE IF NOT EXISTS batting (
        match_date date, batter text, runs int,
        PRIMARY KEY (match_date, batter)
    )""",
    "ALTER TABLE batting ADD COLUMN IF NOT EXISTS team text",
]

SAVE_SQL = """
    INSERT INTO batting (match_date, batter, runs, team) VALUES (%s, %s, %s, %s)
    ON CONFLICT (match_date, batter)
    DO UPDATE SET runs = EXCLUDED.runs, team = EXCLUDED.team
"""

TOP_SQL = """
    SELECT batter, runs FROM batting
    WHERE match_date = %s AND %s IN ('all', team)
    ORDER BY runs DESC LIMIT 3
"""

TEAMS = [
    "all", "Chennai Super Kings", "Delhi Capitals", "Gujarat Titans",
    "Kolkata Knight Riders", "Lucknow Super Giants", "Mumbai Indians", "Punjab Kings",
    "Rajasthan Royals", "Royal Challengers Bangalore", "Royal Challengers Bengaluru",
    "Sunrisers Hyderabad",
]

URL = "https://cricsheet.org/downloads/ipl_json.zip"

def read_matches(path):
    z = zipfile.ZipFile(path)
    return [json.loads(z.read(n)) for n in z.namelist() if n.endswith(".json")]

def add_runs(match, totals):
    for innings in match["innings"]:
        for over in innings["overs"]:
            for ball in over["deliveries"]:
                totals[ball["batter"]] = totals.get(ball["batter"], 0) + ball["runs"]["batter"]

@dag(
    schedule="0 6 * * *",
    params={"team": Param("all", enum=TEAMS)},
    start_date=pendulum.datetime(2008, 4, 18, tz="Asia/Kolkata"),
    catchup=False,
    on_failure_callback=SmtpNotifier(
        to="priya@example.com",
        subject="Airflow: {{ dag.dag_id }} failed",
        html_content="Run {{ run_id }} failed. Open Airflow and check the red step.",
    ),
)
def ipl_report():
    @task(retries=8, retry_delay=timedelta(seconds=15))
    def download_matches():
        path = "/tmp/ipl_json.zip"
        if os.path.exists(path) and time.time() - os.path.getmtime(path) < 12 * 3600:
            age = round((time.time() - os.path.getmtime(path)) / 60)
            print("using the copy downloaded", age, "minutes ago")
            return path
        r = requests.get(URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=60)
        if not r.content.startswith(b"PK"):
            raise ValueError("Got a web page, not the zip file")
        with open(path, "wb") as f:
            f.write(r.content)
        print("downloaded", len(r.content), "bytes to", path)
        return path

    @task
    def count_runs(path, day):
        z = zipfile.ZipFile(path)
        files = [n for n in z.namelist() if n.endswith(".json")]
        matches = [json.loads(z.read(n)) for n in files]
        todays = [m for m in matches if m["info"]["dates"][0] == day]
        print("run date:", day, "| matches that day:", len(todays))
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
            return "count_runs"
        return "no_match_today"

    @task
    def no_match_today(day):
        print("No IPL match on", day)

    @task(trigger_rule="none_failed_min_one_success")
    def update_report(day, team):
        hook = PostgresHook(postgres_conn_id="ipl_db")
        top = hook.get_records(TOP_SQL, parameters=(day, team))
        lines = [f"{name} {r}" for name, r in top] or [f"no runs for team: {team}"]
        people = Variable.get("report_emails").split(",")
        with SmtpHook(smtp_conn_id="smtp_default") as smtp:
            smtp.send_email_smtp(
                to=people, subject=f"IPL report {day} ({team})", html_content="<br>".join(lines)
            )
        print("REPORT:", day, lines, "sent to", people)

    @task
    def save_runs(result):
        hook = PostgresHook(postgres_conn_id="ipl_db")
        for batter, runs in result["runs"].items():
            hook.run(SAVE_SQL, parameters=(result["date"], batter, runs, result["teams"][batter]))
        print("saved", len(result["runs"]), "rows")

    @task
    def check_data(result):
        if len(result["runs"]) == 0:
            raise ValueError("No batters found: the match file looks empty")
        return result

    @task
    def list_seasons(path):
        return sorted({str(m["info"]["season"]) for m in read_matches(path)})

    @task
    def count_season(path, season):
        if season == "2016":
            raise ValueError("2016: broken on purpose")
        totals = {}
        for match in read_matches(path):
            if str(match["info"]["season"]) == season:
                add_runs(match, totals)
        print("season", season, "batters:", len(totals))
        return totals

    @task
    def all_time(results):
        totals = {}
        for season in results:
            for batter, runs in season.items():
                totals[batter] = totals.get(batter, 0) + runs
        for batter in sorted(totals, key=totals.get, reverse=True)[:3]:
            print("ALL TIME:", batter, totals[batter])

    create_table = SQLExecuteQueryOperator(
        task_id="create_table", conn_id="ipl_db", sql=CREATE_SQL
    )
    path = download_matches()
    create_table >> path
    road = has_match(path, day="{{ ds }}")
    counted = count_runs(path, day="{{ ds }}")
    no_match = no_match_today(day="{{ ds }}")
    road >> [counted, no_match]
    saved = save_runs(check_data(counted))
    report = update_report(day="{{ ds }}", team="{{ params.team }}")
    [saved, no_match] >> report
    counted_seasons = count_season.partial(path=path).expand(season=list_seasons(path))
    all_time(counted_seasons)

dag_object = ipl_report()

if __name__ == "__main__":
    dag_object.test()
