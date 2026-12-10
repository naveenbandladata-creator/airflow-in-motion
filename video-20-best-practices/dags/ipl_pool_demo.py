"""Phase 2, Episode 9: a pool. However many copies are ready, only 2 use the database at the same time."""
import time
from datetime import timedelta
import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

SEASONS = ["2007/08", "2009", "2009/10", "2011", "2012", "2013", "2014", "2015", "2016", "2017", "2018", "2019",
           "2020/21", "2021", "2022", "2023", "2024", "2025", "2026"]


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False, tags=["ipl", "phase-2"])
def ipl_pool_demo():
    @task(pool="ipl_db")
    def heavy_query(season):
        n = PostgresHook(postgres_conn_id="ipl_postgres").get_first(
            "SELECT count(*) FROM deliveries d JOIN matches m USING (match_id) WHERE m.season = %s", parameters=(season,))[0]
        time.sleep(15)  # stands in for a slow report query
        print(f"{season}: {n} balls")

    heavy_query.expand(season=SEASONS)


ipl_pool_demo()
