# Episode 39: More workers, same speed. Why?

Branch: `p4-ep39-more-workers`  
Airflow 3.4.1, CeleryExecutor, 2 CPUs. Every time in the video comes from our real runs (27 Dec 2026).

## The race
96 steps, each sleeps 20 seconds.

| Race | Steps at the same time | Time |
|---|---|---|
| 1 worker | 16 | 154 s |
| 2 workers | 16 | 166 s |
| 2 workers, `max_active_tasks=32` | 32 | 94 s |

## Try it
1. Copy `dags/race.py`. It has `max_active_tasks=32` already. Take that word out for races 1 and 2.
2. For the second worker, add `worker2.yaml` to your start command. If your steps start containers (episode 31), add the volume and the group from `docker.yaml` to this worker too.
3. A race with 32 steps at once needs memory. On our machine about 2 GB more. Stop what you don't need, for example Kafka.

## The four limits (normal values). The smallest one wins
| Limit | Value | Where |
|---|---|---|
| one worker | 16 | `AIRFLOW__CELERY__WORKER_CONCURRENCY` |
| one dag | 16 | `max_active_tasks` in the `@dag` line |
| one scheduler | 32 | `AIRFLOW__CORE__PARALLELISM` |
| the default pool | 128 | Admin, Pools |

## A queue
`@task(queue="heavy")` goes to a worker that listens to it: `celery worker -q heavy`  
`mistakes/wrong_queue.py` has a typo in the name. In our test the step stayed queued for 33 minutes. Airflow tried twice more (every 10 minutes), and then it was red.
