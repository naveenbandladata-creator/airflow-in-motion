"""IPL data pipeline, part 2: load the matches into Postgres, then check the data.
Run ipl_ingest (episode 6) first. Data: Cricsheet (https://cricsheet.org), ODC-By licence."""
import json
from pathlib import Path

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

MATCHES = Path("/opt/airflow/data/ipl/matches")
CONN = "ipl_postgres"


@dag(
    schedule="30 7 * * *",                     # 07:30 India time, after ipl_ingest (07:00)
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    tags=["ipl", "airflow-in-motion"],
)
def ipl_load():

    @task
    def create_table():
        PostgresHook(postgres_conn_id=CONN).run("""
            CREATE TABLE IF NOT EXISTS matches (
                match_id        TEXT PRIMARY KEY,
                season          TEXT,
                match_date      DATE,
                team1           TEXT,
                team2           TEXT,
                winner          TEXT,
                venue           TEXT,
                player_of_match TEXT,
                stage           TEXT
            )""")

    @task
    def load_matches():
        rows = []
        for f in sorted(MATCHES.glob("*.json")):
            info = json.loads(f.read_text())["info"]
            outcome = info.get("outcome", {})
            rows.append((
                f.stem, str(info["season"]), info["dates"][0], info["teams"][0], info["teams"][1],
                outcome.get("winner") or outcome.get("eliminator"),   # a tie is decided by a super over
                info.get("venue"), (info.get("player_of_match") or [None])[0], info.get("event", {}).get("stage"),
            ))
        hook = PostgresHook(postgres_conn_id=CONN)
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.executemany("""
                INSERT INTO matches VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (match_id) DO UPDATE SET winner = EXCLUDED.winner""", rows)
        print("loaded", len(rows), "matches")
        return len(rows)

    @task
    def check_data(loaded):
        hook = PostgresHook(postgres_conn_id=CONN)
        total = hook.get_first("SELECT count(*) FROM matches")[0]
        files = len(list(MATCHES.glob("*.json")))
        no_winner = hook.get_first("SELECT count(*) FROM matches WHERE winner IS NULL")[0]
        print("rows in table:", total, "| match files:", files, "| matches with no winner:", no_winner)
        if total != files:
            raise ValueError(f"Row count {total} does not match file count {files}")
        print("data check passed")

    create = create_table()
    loaded = load_matches()
    create >> loaded
    check_data(loaded)


ipl_load()
