# Episode 24: Keep passwords out of Airflow

Branch: `p3-ep24-secrets`  
Airflow 3.4.1 (official docker-compose), Vault 2.2.3. Every output in the video comes from our real runs (22 Dec 2026).

The dags do not change. They are the ones in `video-23-phase2-project`. Only the settings change.

**This is a practice setup, not for production.** Vault runs in practice mode: it forgets everything when it stops.

## Try it
Copy `vault.yaml` and `setup-vault.sh` next to your `docker-compose.yaml`. Then, in a bash terminal:

```bash
export VAULT_ROOT_KEY=$(openssl rand -hex 16)   # the master key, only for setup
export VAULT_READ_KEY=$(openssl rand -hex 16)   # the small key, for Airflow
export IPL_DB_URI='postgresql://USER:PASSWORD@postgres:5432/ipl'
docker compose -f docker-compose.yaml -f vault.yaml up -d
docker compose -f docker-compose.yaml -f vault.yaml exec -T -e IPL_DB_URI -e VAULT_READ_KEY vault sh /setup-vault.sh
```

Then delete the old copy in Airflow (`airflow connections delete ipl_db`) and run the dag again. If it is green now, the password comes from the safe.

To see the mistake from the video, run `export VAULT_FOLDER=connection` before `up -d`.

## Remember
- Old backups still have the old password. After you move it, change it.
- The small key stops after 32 days. Renew it, or your dags will stop.
- In a real setup, also set `FERNET_KEY`.

## Files
- `vault.yaml`: adds Vault and the two Airflow settings
- `setup-vault.sh`: fills the safe and makes the read-only key
- `print_password.py`: a small test dag that shows when the stars miss a password
- `proof/results.txt`: the real results
