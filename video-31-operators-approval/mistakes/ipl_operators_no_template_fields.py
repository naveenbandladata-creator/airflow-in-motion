"""Our own operator: count the rows of a table, fail if there are too few."""
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import BaseOperator


class TableRowCountOperator(BaseOperator):
    def __init__(self, *, table: str, min_rows: int, conn_id: str = "ipl_dbt", **kwargs):
        super().__init__(**kwargs)
        self.table, self.min_rows, self.conn_id = table, min_rows, conn_id

    def execute(self, context):
        n = PostgresHook(postgres_conn_id=self.conn_id).get_first(f"SELECT count(*) FROM {self.table}")[0]
        self.log.info("%s has %s rows (need at least %s)", self.table, n, self.min_rows)
        if n < self.min_rows:
            raise ValueError(f"{self.table}: {n} rows, expected at least {self.min_rows}")
        return n
