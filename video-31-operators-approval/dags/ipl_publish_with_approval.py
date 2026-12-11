"""Phase 3, Episode 9: our own operator checks the table, a person approves, then we publish."""
import pendulum
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import dag, task
from ipl_operators import TableRowCountOperator


@dag(schedule=None, start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"), catchup=False,
     params={"table": "analytics.orange_cap"}, tags=["ipl", "phase-3"])
def ipl_publish_with_approval():
    count = TableRowCountOperator(task_id="count_rows", table="{{ params.table }}", min_rows=19)

    approve = ApprovalOperator(
        task_id="approve_publish",
        subject="Publish the orange cap table?",
        body="count_rows found {{ ti.xcom_pull(task_ids='count_rows') }} rows in {{ params.table }}.",
    )

    @task
    def publish():
        print("published: analytics.orange_cap is now visible to the stats team")

    count >> approve >> publish()


ipl_publish_with_approval()
