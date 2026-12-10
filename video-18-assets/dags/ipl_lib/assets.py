"""The IPL assets, defined once and imported by the dags that produce or use them."""
from airflow.sdk import Asset

BALLS = Asset("ipl_balls")
MATCHES = Asset("ipl_matches")
