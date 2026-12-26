# Episode 36: Which part of Airflow just died?

Branch: `p4-ep36-which-part-died`  
Airflow 3.4.1 (official docker-compose). Every number in the video comes from our real runs (26-27 Dec 2026).

## The answer sheet
| What you see | Dead part | What it does |
|---|---|---|
| a new dag file never shows up | dag processor | reads the files |
| the run stays queued, no steps | scheduler | decides what runs |
| the run is running, the step stays queued | worker | does the work |
| a step stays deferred | triggerer | watches for things |
| no screen at all | API server | everyone talks through it |

## Play it
1. Copy the dags. `hello` is for rounds 2 and 3, `wait_a_little` for round 4, `long_step` for round 5.
2. Stop one part: `docker compose stop airflow-scheduler`. Start a dag. What do you see?
3. Start the part again: `docker compose start airflow-scheduler`

## Good to know
- The health line on the home page shows the metadata database, scheduler, triggerer and dag processor. It does not show the worker.
- When the API server is down, a running step finishes its work but can't report it. In our test it ended red.
- `mistakes/slow_file.py` downloads at the top of the file. Don't leave it in your dags folder: Airflow would download the file about every 30 seconds.
- To see how long each file takes: `docker compose logs airflow-dag-processor`, or the column `last_parse_duration` in the table `dag`.
