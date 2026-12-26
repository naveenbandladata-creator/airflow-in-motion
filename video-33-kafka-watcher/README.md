# Episode 33: Run when a message arrives (Kafka)

Branch: `p3-ep33-kafka-watcher`  
Airflow 3.4.1, Kafka 4.1.0 in one small container (about 320 MB). Every number in the video comes from our real runs (26 Dec 2026).

## Try it
1. Build with this `Dockerfile`: two new providers (Kafka and common messaging).
2. Add `kafka.yaml` to your start command, then `docker compose ... up -d`.
3. Make the letterbox: `./create_topic.sh`
4. Put the connection `kafka_default` in the safe. In your shell:
   `export KAFKA_CONN='{"conn_type": "kafka", "extra": {"bootstrap.servers": "kafka:9092", "group.id": "ipl", "auto.offset.reset": "earliest"}}'`
   and run `setup-vault.sh` as in episode 24, with `-e KAFKA_CONN` added.
5. Copy `dags/ipl_match.py`. Switch `ipl_report` off, so the report isn't made twice. Switch `ipl_match` on.
6. `./send_match.sh 2026-05-31`. You should see a new run, without a click.

## Three ways to start it
- a message: the day is in the message
- 6 in the morning: it reports yesterday
- by hand or from a script, with `{"day": "2026-05-24"}` as the configuration

## Good to know
- A run from a message has no run date, so `ds` is undefined. That is why `read_event` finds the day.
- If the triggerer is off, the message waits in Kafka. In our test the run came 61 s after the triggerer started again.
- The same message can come twice. Then there are two runs and two emails. The rows in the table stay right, because saving is an upsert.
- This dag has no deadline alert (episode 22). That one counts from the run date, which a message run doesn't have.
