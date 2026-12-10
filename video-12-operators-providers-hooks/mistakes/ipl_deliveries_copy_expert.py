# MISTAKE (psycopg 2 style): fails on Airflow 3.4 with psycopg 3: AttributeError: 'Cursor' object has no attribute 'copy_expert'
"""Phase 2, Episode 1: operators, providers and hooks.
Loads every IPL ball (Cricsheet ball-by-ball data) into Postgres.
- BashOperator           (standard provider)   counts the match files
- SQLExecuteQueryOperator (common.sql provider) creates the table, and asks a question
- PostgresHook           (postgres provider)   bulk-loads the rows with COPY
"""
import csv, io

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

from ipl_lib.balls import COLUMNS, MATCHES, read_balls

@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_deliveries():
    count_files = BashOperator(
        task_id="count_files",
        bash_command=f"ls {MATCHES}/*.json | wc -l",
    )

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="ipl_postgres",
        sql="""
            CREATE TABLE IF NOT EXISTS deliveries (
                match_id TEXT, innings INT, over_no INT, ball_no INT,
                batting_team TEXT, batter TEXT, bowler TEXT,
                runs_batter INT, runs_extras INT, runs_total INT,
                wicket_kind TEXT, player_out TEXT, super_over BOOLEAN,
                PRIMARY KEY (match_id, innings, over_no, ball_no)
            );
        """,
    )

    @task
    def load_balls():
        hook = PostgresHook(postgres_conn_id="ipl_postgres")
        buf = io.StringIO()
        w = csv.writer(buf)
        n = 0
        for row in read_balls():
            w.writerow(["" if v is None else v for v in row]); n += 1
        buf.seek(0)
        conn = hook.get_conn()
        with conn, conn.cursor() as cur:          # one transaction: empty the table, then load
            cur.execute("TRUNCATE deliveries")
            cur.copy_expert(f"COPY deliveries ({', '.join(COLUMNS)}) FROM STDIN WITH (FORMAT csv, NULL '')", buf)
        print(f"loaded {n} balls with COPY")
        return n

    top_scorers = SQLExecuteQueryOperator(
        task_id="top_scorers",
        conn_id="ipl_postgres",
        sql="""
            SELECT batter, SUM(runs_batter) AS runs
            FROM deliveries WHERE NOT super_over
            GROUP BY batter ORDER BY runs DESC LIMIT 5;
        """,
    )

    count_files >> create_table >> load_balls() >> top_scorers


ipl_deliveries()
