FROM apache/airflow:3.4.1
RUN uv venv --python 3.11 /opt/airflow/old_venv \
 && uv pip install --python /opt/airflow/old_venv/bin/python "pandas==1.5.3" "numpy<2"
# Ep 28: Cosmos in Airflow's Python, dbt in its own Python
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" astronomer-cosmos==1.16.1
RUN python -m venv /opt/airflow/dbt_venv \
 && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core==1.11.17 dbt-postgres==1.11.0
# Ep 30: open storage by address
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" s3fs==2026.9.0
# Ep 33: listen to Kafka
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-apache-kafka apache-airflow-providers-common-messaging
