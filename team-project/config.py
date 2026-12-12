import os

S3_BUCKET = "ipl-exports"
# keys come from the environment (an Airflow connection in production), never from Git
AWS_ACCESS_KEY_ID = os.environ.get("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY")
