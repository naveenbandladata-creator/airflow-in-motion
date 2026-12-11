"""Phase 3, Episode 4: three ways to run code that needs its own packages."""
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

SQL = """
SELECT d.batter, d.runs_batter, COUNT(*) AS balls
FROM deliveries d JOIN matches m USING (match_id)
WHERE m.season = '2026'
GROUP BY d.batter, d.runs_batter
"""


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-3"])
def ipl_isolation():
    @task
    def season_rows():
        rows = PostgresHook(postgres_conn_id="ipl_warehouse").get_records(SQL)
        print(f"{len(rows)} rows for 2026")
        return [list(r) for r in rows]          # plain lists travel through XCom

    # 1. a new virtual environment, built for every run
    @task.virtualenv(requirements=["polars==2.2.0"], system_site_packages=False)
    def top_scorers_venv(rows):
        import sys, polars as pl
        print("python", sys.version.split()[0], "| polars", pl.__version__)
        df = pl.DataFrame(rows, schema=["batter", "runs", "balls"], orient="row")
        top = (df.group_by("batter")
                 .agg((pl.col("runs") * pl.col("balls")).sum().alias("total"),
                      pl.col("balls").filter(pl.col("runs") == 6).sum().alias("sixes"))
                 .sort("total", descending=True).head(5))
        print(top)
        return top.rows()

    # 2. a virtual environment that already exists (built once, in the image)
    @task.external_python(python="/opt/airflow/polars_venv/bin/python")
    def top_scorers_external(rows):
        import sys, polars as pl
        print("python", sys.version.split()[0], "| polars", pl.__version__)
        df = pl.DataFrame(rows, schema=["batter", "runs", "balls"], orient="row")
        top = (df.group_by("batter")
                 .agg((pl.col("runs") * pl.col("balls")).sum().alias("total"),
                      pl.col("balls").filter(pl.col("runs") == 6).sum().alias("sixes"))
                 .sort("total", descending=True).head(5))
        print(top)
        return top.rows()

    # 3. a whole container: its own operating system and its own Python
    @task.docker(image="python:3.12-slim", auto_remove="success")
    def top_scorers_docker(rows):
        import sys
        print("python", sys.version.split()[0], "inside a container")
        total, sixes = {}, {}
        for batter, runs, balls in rows:
            total[batter] = total.get(batter, 0) + runs * balls
            if runs == 6:
                sixes[batter] = sixes.get(batter, 0) + balls
        top = sorted(total.items(), key=lambda kv: kv[1], reverse=True)[:5]
        for b, t in top:
            print(f"{b:<22}{t:>5}{sixes.get(b, 0):>4}")
        return top

    rows = season_rows()
    top_scorers_venv(rows)
    top_scorers_external(rows)
    top_scorers_docker(rows)


ipl_isolation()
