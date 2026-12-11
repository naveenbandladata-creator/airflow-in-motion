# Episode 28 (Phase 3, Ep 6): Files to the warehouse through S3 storage

Storage: SeaweedFS, S3-compatible, from `docker-compose.stack.yaml` (video 23). MinIO gave `pull access denied` (it stopped publishing images in October 2025).

Connection `ipl_s3` (in Vault), an AWS connection pointed at our storage:
```
vault kv put airflow/connections/ipl_s3 conn_uri='aws://ACCESS_KEY:SECRET_KEY@/?endpoint_url=http%3A%2F%2Fs3%3A8333&region_name=us-east-1'
```
On real AWS, drop `endpoint_url`.

## Files
- `dags/ipl_partner_drop.py`: plays the partner. Uploads the 74 IPL 2026 match files to `s3://ipl-landing/2026/`, then an empty `2026/_SUCCESS`. Param `slow=true` takes a 90 s break after 10 files.
- `dags/ipl_s3_to_warehouse.py`: `S3KeySensor` on `2026/_SUCCESS` (deferrable), load with an upsert by `match_id`, check the count.
- `mistakes/mistake_s3_wildcard.py`: waits for `2026/*.json` with `wildcard_match=True`.

## What we saw (real)
- Wildcard + slow partner: partner `10 files uploaded, the partner takes a break` (14:20:33), sensor `Trigger fired event` (14:20:43), load `read 10 files` (14:20:49). The run said success.
- `_SUCCESS` + slow partner: sensor deferred 14:22:24, fired 14:24:27, `read 74 files, upserted 74 rows`.
- Second load into the same table: still 74 rows.

Data: [Cricsheet](https://cricsheet.org), ODC-By licence.
