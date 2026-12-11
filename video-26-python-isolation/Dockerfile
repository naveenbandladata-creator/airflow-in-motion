FROM apache/airflow:3.4.0
# Cosmos runs inside Airflow; dbt and polars get their own virtual environments so their packages never clash with Airflow's
RUN pip install --no-cache-dir "astronomer-cosmos==1.16.0" && \
    python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-core==1.11.17" "dbt-postgres==1.11.0" && \
    python -m venv /opt/airflow/polars_venv && \
    /opt/airflow/polars_venv/bin/pip install --no-cache-dir "polars==2.2.0"
