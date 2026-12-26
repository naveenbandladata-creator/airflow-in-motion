# Episode 31: Heavy work outside Airflow (Spark in its own container)

Branch: `p3-ep31-spark-docker`  
Airflow 3.4.1, Docker provider 4.6.1, Spark 4.0.1. Every output in the video comes from our real runs (26 Dec 2026).

Airflow starts the heavy work and waits. It does not do the heavy work.

## Try it
1. Put `docker.yaml` next to your compose file and add it to your start command:
   `docker compose -f docker-compose.yaml -f vault.yaml -f storage.yaml -f docker.yaml up -d`
2. Is `996` right for your computer? Start once without the `group_add` line, then run
   `docker compose exec airflow-worker stat -c %g /var/run/docker.sock`
3. Copy the folder `jobs`. Then get the matches once, next to it:
   download `ipl_json.zip` from https://cricsheet.org/downloads/ and unpack it into a folder `balls`.
4. In `dags/ipl_history_spark.py`, change two lines at the top: `LAB` (run `pwd`) and `NETWORK` (run `docker network ls`).
5. Start the dag. You should see Spark's log inside the Airflow log, and a new table `all_time_runs`.

## The mistakes
- `mistakes/heavy_step.py`: three heavy steps in a worker with 1 GB. For the same test, add `mem_limit: 1000m` and the folder `./balls:/opt/airflow/balls:ro` to the worker.
- `Mount(source="/opt/airflow/jobs", ...)`: "bind source path does not exist". Docker looks on your computer, not inside the worker.
- `mem_limit="300m"`: `StatusCode: 137`. The container was killed.

## Good to know
- Spark prints `FileNotFoundException: File /balls/*.json does not exist` once at the start. It only checks the star as a file name. The job goes on.
- `docker.sock` gives the worker almost full control of your computer. That is fine at home. In a company, use Kubernetes or a separate Spark cluster.
