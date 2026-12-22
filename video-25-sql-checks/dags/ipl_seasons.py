import pendulum
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from ipl_common import CREATE_SQL, HISTORY, create_stage, download_matches, drop_stage, publish, read_matches


@dag(schedule=None, start_date=pendulum.datetime(2008, 4, 18, tz="Asia/Kolkata"))
def ipl_seasons():
    """All old seasons. Start it by hand, when we need it."""
    @task
    def list_seasons(path):
        return sorted({str(m["info"]["season"]) for m in read_matches(path)})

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

    create_table = SQLExecuteQueryOperator(task_id="create_table", conn_id="ipl_db", sql=CREATE_SQL)
    path = download_matches()
    table = create_stage(run_id="{{ run_id }}")
    create_table >> [path, table]
    loaded = load_season.partial(path=path, table=table).expand(season=list_seasons(path))
    # ipl_history, not ipl_batting: loading old seasons must not send an email
    loaded >> publish.override(outlets=[HISTORY])(table) >> drop_stage(table).as_teardown(setups=table)


ipl_seasons()
