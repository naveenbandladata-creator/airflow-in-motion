import pendulum
from airflow.sdk import Asset, Param, Variable, dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.smtp.hooks.smtp import SmtpHook

BATTING = Asset("ipl_batting")

TOP_SQL = """
    SELECT batter, runs FROM batting
    WHERE match_date = %s ORDER BY runs DESC LIMIT 3
"""

@dag(schedule=[BATTING], start_date=pendulum.datetime(2008, 4, 18, tz="Asia/Kolkata"), catchup=False)
def ipl_publish():
    @task
    def send_report(*, triggering_asset_events):
        day = triggering_asset_events[BATTING][-1].extra["day"]
        top = PostgresHook("ipl_db").get_records(TOP_SQL, parameters=(day,))
        lines = [f"{name} {r}" for name, r in top] or ["no runs found"]
        with SmtpHook(smtp_conn_id="smtp_default") as smtp:
            smtp.send_email_smtp(
                to=Variable.get("report_emails").split(","),
                subject=f"IPL report {day}", html_content="<br>".join(lines),
            )
        print("REPORT:", day, lines)

    send_report()

ipl_publish()
