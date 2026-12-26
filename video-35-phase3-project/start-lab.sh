#!/bin/bash
# starts the lab and fills Vault again (practice mode forgets everything)
cd "$(dirname "$0")"; set -a; . ./.env; set +a
docker compose up -d "$@" 2>&1 | tail -1
for i in $(seq 40); do docker compose exec -T vault vault status -address=http://127.0.0.1:8200 >/dev/null 2>&1 && break; sleep 2; done
export IPL_DB_URI=postgresql://airflow:airflow@postgres:5432/ipl SMTP_URI='smtp://mailbox:1025/?disable_ssl=true&disable_tls=true&from_email=airflow%40example.com'
export S3_URI="aws://$S3_KEY:$S3_SECRET@/?endpoint_url=http%3A%2F%2Fs3%3A8333&region_name=us-east-1"
export KAFKA_CONN='{"conn_type": "kafka", "extra": {"bootstrap.servers": "kafka:9092", "group.id": "ipl", "auto.offset.reset": "earliest"}}'
docker compose exec -T -e KAFKA_CONN -e IPL_DB_URI -e SMTP_URI -e S3_URI -e VAULT_READ_KEY vault sh /setup-vault.sh >/tmp/vault.log 2>&1
for i in $(seq 60); do curl -s localhost:8080/api/v2/monitor/health | grep -q '"scheduler":{"status":"healthy"' && break; sleep 3; done; docker compose ps --format '{{.Service}} {{.Status}}'
