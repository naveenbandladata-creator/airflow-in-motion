# Episode 35: Phase 3 project, the IPL platform version 3

Branch: `p3-ep35-phase3-project`  
Airflow 3.4.1, Kafka 4.1.0, Spark 4.0.1, dbt 1.11, Cosmos 1.16.1, Vault, SeaweedFS. Every number in the video comes from our real runs (26 Dec 2026).

One Kafka message starts one dag: wait for the marker file, load, check, publish to the table, Spark and dbt side by side, ask Priya, send the report.

## Start the whole lab
1. Take the official `docker-compose.yaml` of Airflow 3.4.1. Switch it to `build: .` (episode 26), and set `AIRFLOW__CORE__LOAD_EXAMPLES` to `'false'`.
2. Copy everything from this folder next to it. Copy `env.example` to `.env` and choose your own values.
3. Change `996` in `docker.yaml` (episode 31), and `LAB` and `NETWORK` at the top of `dags/ipl_match.py`.
4. Unpack the Cricsheet zip into a folder `balls` (episode 31).
5. `docker compose build`, then create the database once: `docker compose up -d postgres` and `docker compose exec postgres psql -U airflow -c "CREATE DATABASE ipl;"`
6. `./start-lab.sh` starts everything and fills Vault. Then `./create_topic.sh`.
7. Set the variable once: `docker compose exec airflow-scheduler airflow variables set report_emails priya@example.com`
8. Switch on `ipl_match`, `ipl_publish` and `partner_day`. Leave `ipl_report` off.

## Run it
Start `partner_day` with a match day, for example `2026-05-31`. It sends the files, the marker, and the message. After about a minute and a half, `ask_priya` waits for an answer. Approve it, and read the email at http://localhost:8025

## Break it
- `partner_day` with `bad_score` on: `check_stage` is red, the real table doesn't change.
- `partner_day` with `send_marker` off: `wait_marker` is red after its time limit (10 minutes).

## Memory
The whole lab needed 4.2 GB at its highest point. 8 GB is tight, 16 GB is fine. If yours is slow, set `mem_limit` of Spark lower, but not under 1 GB.
