# Episode 29 (Phase 3, Ep 7): Spark from Airflow, in its own container

The Airflow image has no Java. One `DockerOperator` starts `apache/spark:4.0.1`, runs `spark_jobs/toss.py`, and the next task loads the result into Postgres.

## Setup
- Put `spark_jobs/toss.py` in `dags/spark_jobs/`.
- `docker-compose.stack.yaml` (updated): the worker has the Docker socket, and **every** Airflow service gets `HOST_PROJECT_DIR: ${PWD}`.

## Four real errors, in order
1. Worker paths as mount sources (`mistakes/mistake_spark_worker_paths.py`): `invalid mount config for type "bind": bind source path does not exist: /opt/airflow/dags/spark_jobs`. Docker runs on the host; mounts need host paths.
2. `HOST_PROJECT_DIR` set on the worker only: the dag processor failed with `KeyError: 'HOST_PROJECT_DIR'`. It reads the dag file too.
3. `matches read: 1243`, then `java.io.IOException: Mkdirs failed to create file:/data/out/toss_by_season/...`. The image runs as user `spark` (uid 185); the data folder is `50000:0`, group-writable.
4. `user="50000"`: `basedir must be absolute: ?/.ivy2.5.2/local`, then (with an ivy path) `KerberosAuthException: ... invalid null input: name`. A user with no name breaks Java/Hadoop.
Fix: `user="spark:0"`, the image's own user in group 0 (the official compose runs Airflow as `AIRFLOW_UID:0`).

## Result (real)
Spark task 71 s; `upserted 19 seasons` into `analytics.toss_by_season`. Of 1,218 matches with a winner, the toss winner won 628 (51.6%); captains chose to field 810 times (66.5%); 2026: 60 of 72.

Data: [Cricsheet](https://cricsheet.org), ODC-By licence.
