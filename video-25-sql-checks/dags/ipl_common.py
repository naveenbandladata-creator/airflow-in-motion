"""Steps that more than one IPL dag uses. This file makes no dag by itself."""
import json, os, re, time, zipfile
import requests
from datetime import timedelta
from airflow.sdk import Asset, task, task_group
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.common.sql.operators.sql import SQLTableCheckOperator

BATTING = Asset("ipl_batting")    # one match day is ready
HISTORY = Asset("ipl_history")    # all old seasons are ready

URL = "https://cricsheet.org/downloads/ipl_json.zip"

CREATE_SQL = [
    """CREATE TABLE IF NOT EXISTS batting (
        match_date date, batter text, runs int,
        PRIMARY KEY (match_date, batter)
    )""",
    "ALTER TABLE batting ADD COLUMN IF NOT EXISTS team text",
]


def read_matches(path):
    z = zipfile.ZipFile(path)
    return [json.loads(z.read(n)) for n in z.namelist() if n.endswith(".json")]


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
def create_stage(run_id):
    table = "staging_" + re.sub("[^a-z0-9]", "_", run_id.lower())
    PostgresHook("ipl_db").run(f"CREATE TABLE {table} (LIKE batting INCLUDING ALL)")
    print("created", table)
    return table


@task
def save_runs(result, table):
    rows = [(result["date"], b, r, result["teams"][b]) for b, r in result["runs"].items()]
    PostgresHook("ipl_db").insert_rows(
        table, rows, target_fields=["match_date", "batter", "runs", "team"],
        replace=True, replace_index=["match_date", "batter"],  # safe to re-run
    )
    print("saved", len(rows), "rows to", table)


@task
def publish(table):
    PostgresHook("ipl_db").run(f"""INSERT INTO batting (match_date, batter, runs, team)
        SELECT match_date, batter, runs, team FROM {table}
        ON CONFLICT (match_date, batter)
        DO UPDATE SET runs = EXCLUDED.runs, team = EXCLUDED.team""")
    print("copied", table, "to batting")


@task
def drop_stage(table):
    PostgresHook("ipl_db").run(f"DROP TABLE IF EXISTS {table}")
    print("dropped", table)


@task_group
def save_checked(result):
    stage = create_stage(run_id="{{ run_id }}")
    check_stage = SQLTableCheckOperator(
        task_id="check_stage", conn_id="ipl_db", table=stage,
        checks={
            "has_rows": {"check_statement": "COUNT(*) > 0"},
            "has_team": {"check_statement": "COUNT(*) = COUNT(team)"},
            "score_ok": {"check_statement": "MAX(runs) <= 200"},
        },
    )
    result >> stage    # a rest day skips all of this
    save_runs(result, stage) >> check_stage >> publish(stage) >> drop_stage(stage).as_teardown(setups=stage)
