"""IPL Platform v2, part 1: wait for match files, load each one (safe to rerun), then announce the asset."""
import shutil
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag, task
from ipl_lib.platform import CREATE, INCOMING, PLATFORM_BALLS, PROCESSED, read_match


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "platform-v2"],
     default_args={"retries": 2, "retry_delay": timedelta(seconds=30), "execution_timeout": timedelta(minutes=10)})
def ipl_platform_ingest():
    wait = FileSensor(task_id="wait_for_files", filepath=str(INCOMING / "*.json"), poke_interval=30,
                      timeout=1800, deferrable=True)

    tables = SQLExecuteQueryOperator(task_id="create_tables", conn_id="ipl_postgres", sql=CREATE)

    @task
    def list_files():
        return sorted(str(p) for p in INCOMING.glob("*.json"))

    @task(pool="ipl_db", map_index_template="{{ match_file }}")
    def load_match(path):
        from airflow.sdk import get_current_context
        get_current_context()["match_file"] = Path(path).name
        match, balls = read_match(path)
        hook = PostgresHook(postgres_conn_id="ipl_postgres")
        with hook.get_conn() as conn, conn.cursor() as cur:
            # delete first, so loading the same file twice never doubles the data
            cur.execute("DELETE FROM p2_balls WHERE match_id = %s", (match[0],))
            cur.execute("DELETE FROM p2_matches WHERE match_id = %s", (match[0],))
            cur.execute("INSERT INTO p2_matches VALUES (%s, %s, %s, %s, %s, %s)", match)
            cur.executemany("INSERT INTO p2_balls VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)", balls)
        PROCESSED.mkdir(parents=True, exist_ok=True)
        shutil.move(path, PROCESSED / Path(path).name)
        print(f"{match[1]} {match[2]}: {match[3]} vs {match[4]}, {len(balls)} balls loaded")
        return match[0]          # a task that returns None leaves nothing for announce to count

    @task(outlets=[PLATFORM_BALLS])
    def announce(results):
        ids = list(results)
        print(f"{len(ids)} match file(s) loaded: {ids}")

    files = list_files()
    wait >> tables >> files          # look for files only after the sensor found one
    loaded = load_match.expand(path=files)
    announce(loaded)


ipl_platform_ingest()
