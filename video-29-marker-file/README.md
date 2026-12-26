# Episode 29: Airflow said success. 64 files were missing

Branch: `p3-ep29-marker-file`  
Airflow 3.4.1, SeaweedFS 3.99 as a small S3. Every number in the video comes from our real runs (26 Dec 2026).

Don't wait for the first file. Wait for the marker file, which the sender writes last.

## Try it
1. Put `storage.yaml`, `s3-setup.sh` and this `setup-vault.sh` next to your compose file. In `.env`, choose your own `S3_KEY` and `S3_SECRET`.
2. Start it with the files you already use, plus the new one:
   `docker compose -f docker-compose.yaml -f vault.yaml -f storage.yaml up -d`
3. Put the connection `ipl_s3` in the safe (Vault, episode 24). In your shell:
   `export S3_URI="aws://$S3_KEY:$S3_SECRET@/?endpoint_url=http%3A%2F%2Fs3%3A8333&region_name=us-east-1"`
   and then run `setup-vault.sh` as in episode 24, with `-e S3_URI` added.
4. Copy the dags. `partner_sends` plays the slow partner. It needs `ipl_common.py` from episode 25.
5. Start `partner_sends`, wait until its log says "sent 10 files", then start `wait_wrong`. You should see `match files here: 10`.
6. Start `partner_sends` again, and then `wait_right`. You should see 74.

## Good to know
- Without `wildcard_match=True`, the sensor looks for a file whose name is really `*.json`.
- Use a new folder for every delivery, or delete the old marker first (our `partner_sends` does that). An old marker also says "that is all".
- If the marker never comes, the sensor fails at its time limit. Red is better than wrong.
