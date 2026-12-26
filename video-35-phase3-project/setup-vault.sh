#!/bin/sh
# Fill the lab safe. Vault in practice mode forgets everything when it stops, so run this after each start:
#   docker compose exec -T -e IPL_DB_URI -e SMTP_URI -e VAULT_READ_KEY vault sh /setup-vault.sh
# IPL_DB_URI looks like postgresql://user:password@postgres:5432/ipl . Keep it in your shell, not in a file.
set -eu
export VAULT_ADDR=http://127.0.0.1:8200 VAULT_TOKEN="$VAULT_DEV_ROOT_TOKEN_ID"
vault audit list >/dev/null 2>&1 || vault audit enable file file_path=stdout
vault kv put secret/connections/ipl_db conn_uri="$IPL_DB_URI"
[ -z "${SMTP_URI:-}" ] || vault kv put secret/connections/smtp_default conn_uri="$SMTP_URI"
[ -z "${S3_URI:-}" ] || vault kv put secret/connections/ipl_s3 conn_uri="$S3_URI"
[ -z "${KAFKA_CONN:-}" ] || vault kv put secret/connections/kafka_default conn_uri="$KAFKA_CONN"
vault policy write airflow-read - <<'P'
path "secret/data/connections/*" { capabilities = ["read"] }
P
# A small key for Airflow: it can only read, and only this folder.
vault token create -id="$VAULT_READ_KEY" -policy=airflow-read -display-name=airflow >/dev/null
echo "read-only key made"
