# MISTAKE: importing another dag file runs its dag again: AirflowDagDuplicatedIdException
"""Phase 2, Episode 1: three ways to load the same 295,732 balls, timed.
1. row by row: one INSERT per ball  2. hook.insert_rows (batched)  3. COPY (in ipl_deliveries)"""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

from ipl_deliveries import COLUMNS, read_balls

INSERT = f"INSERT INTO deliveries_slow ({', '.join(COLUMNS)}) VALUES ({', '.join(['%s'] * len(COLUMNS))})"


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_deliveries_slow():
    @task
    def row_by_row():
        hook = PostgresHook(postgres_conn_id="ipl_postgres")
        hook.run("CREATE TABLE IF NOT EXISTS deliveries_slow (LIKE deliveries INCLUDING ALL); TRUNCATE deliveries_slow;")
        conn = hook.get_conn()
        n = 0
        with conn, conn.cursor() as cur:
            for row in read_balls():
                cur.execute(INSERT, row); n += 1
        print(f"loaded {n} balls, one INSERT each")
        return n

    @task
    def insert_rows():
        hook = PostgresHook(postgres_conn_id="ipl_postgres")
        hook.run("TRUNCATE deliveries_slow;")
        rows = list(read_balls())
        hook.insert_rows("deliveries_slow", rows, target_fields=COLUMNS, commit_every=5000)
        print(f"loaded {len(rows)} balls with insert_rows")
        return len(rows)

    row_by_row() >> insert_rows()


ipl_deliveries_slow()
