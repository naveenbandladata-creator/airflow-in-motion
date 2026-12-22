import json, os, re, time, zipfile
import pendulum, requests
from datetime import timedelta
from airflow.sdk import Asset, AsyncCallback, DeadlineAlert, DeadlineReference, dag, task, task_group
from airflow.providers.postgres.hooks.postgres import PostgresHook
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

ALL_TIME_SQL = """
    SELECT batter, sum(runs) FROM batting
    GROUP BY batter ORDER BY 2 DESC LIMIT 3
"""

BATTING = Asset("ipl_batting")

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
    start_date=pendulum.datetime(2008, 4, 18, tz="Asia/Kolkata"),
    catchup=False,
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=1),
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
    @task(retries=8, retry_delay=timedelta(seconds=15))
    def download_matches():
        time.sleep(150)  # a slow morning, on purpose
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
    def create_stage(run_id):
        table = "staging_" + re.sub("[^a-z0-9]", "_", run_id.lower())
        PostgresHook("ipl_db").run(f"CREATE TABLE {table} (LIKE batting INCLUDING ALL)")
        return table

    @task
    def load_season(path, season, table):
        rows = {}
        for m in read_matches(path):
            if str(m["info"]["season"]) == season:
                for innings in m["innings"]:
                    for over in innings["overs"]:
                        for ball in over["deliveries"]:
                            key = (m["info"]["dates"][0], ball["batter"])
                            rows.setdefault(key, [0, innings["team"]])[0] += ball["runs"]["batter"]
        PostgresHook("ipl_db").insert_rows(
            table, [(d, b, r, t) for (d, b), (r, t) in rows.items()],
            target_fields=["match_date", "batter", "runs", "team"],
            replace=True, replace_index=["match_date", "batter"],  # safe to re-run
        )
        print("season", season, "rows:", len(rows))

    @task
    def merge(table):
        hook = PostgresHook("ipl_db")
        hook.run(f"""INSERT INTO batting (match_date, batter, runs, team)
            SELECT match_date, batter, runs, team FROM {table}
            ON CONFLICT (match_date, batter)
            DO UPDATE SET runs = EXCLUDED.runs, team = EXCLUDED.team""")
        for name, runs in hook.get_records(ALL_TIME_SQL):
            print("ALL TIME:", name, runs)

    @task
    def drop_stage(table):
        PostgresHook("ipl_db").run(f"DROP TABLE IF EXISTS {table}")
        print("dropped", table)

    create_table = SQLExecuteQueryOperator(
        task_id="create_table", conn_id="ipl_db", sql=CREATE_SQL
    )
    path = download_matches()
    create_table >> path

    @task_group
    def match_day(path):
        counted = count_runs(path, day="{{ ds }}")
        no_match = no_match_today(day="{{ ds }}")
        has_match(path, day="{{ ds }}") >> [counted, no_match]
        save_runs(check_data(counted))

    @task_group
    def seasons(path):
        table = create_stage(run_id="{{ run_id }}")
        loaded = load_season.partial(path=path, table=table).expand(season=list_seasons(path))
        loaded >> merge(table) >> drop_stage(table).as_teardown(setups=table)

    ready = data_ready(day="{{ ds }}")
    match_day(path) >> ready >> seasons(path)

dag_object = ipl_report()

if __name__ == "__main__":
    dag_object.test()
