# Episode 23 (Phase 3, Ep 1): Secrets done properly (masking, Fernet, Vault)

Phase 3 runs Airflow next to the rest of a data stack. `stack/` has the extra pieces (local learning setup, **not production**):
- `docker-compose.stack.yaml`: Vault (dev mode), S3-compatible storage (SeaweedFS), the Vault secrets backend on every Airflow service, and the Docker socket for DockerOperator (later episodes).
- `Dockerfile`: Airflow 3.4.0 + Cosmos + dbt in its own virtual environment (Episode 27).
- `s3.json`: a local-only S3 key for the storage container.

Use it: put `Dockerfile` next to the official compose file, then in `.env`:
```
AIRFLOW_IMAGE_NAME=ipl-airflow:3.4.0-p3
COMPOSE_FILE=docker-compose.yaml:docker-compose.stack.yaml
```
`docker build -t ipl-airflow:3.4.0-p3 .` then `docker compose up -d`.

## What we ran (real output)
- `dags/ipl_secrets_masking.py`: a variable named `ipl_warehouse_password` was shown as `***`; `ipl_warehouse_pass` was printed. Masking goes by the name (password, secret, token, api_key, access_key and a few more).
- The connection password `airflow` was printed in plain text. Airflow never masks the value `airflow` (it is on a skip list in Airflow's own code), so change default passwords.
- `airflow connections get ... -o json` shows the password in plain text, even though the database stores it encrypted with the Fernet key.
- Vault: `vault kv put airflow/connections/ipl_warehouse conn_uri=postgresql://ipl_reader:...@postgres:5432/ipl`
  - before the backend: `The conn_id 'ipl_warehouse' isn't defined`
  - after: `connected as ipl_reader: 1243 matches`
- Lookup order: secrets backend, then environment variables, then Airflow's database. The same variable in both places: the task got the Vault value.
- Rotation: changed the password in Postgres only: `FATAL: password authentication failed for user "ipl_reader"`. One `vault kv put` later, the dag worked. No restart.

The token in the compose file is Vault's dev token. In production, use AppRole or Kubernetes auth.
