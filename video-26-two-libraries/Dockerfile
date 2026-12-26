FROM apache/airflow:3.4.1
RUN uv venv --python 3.11 /opt/airflow/old_venv \
 && uv pip install --python /opt/airflow/old_venv/bin/python "pandas==1.5.3" "numpy<2"
