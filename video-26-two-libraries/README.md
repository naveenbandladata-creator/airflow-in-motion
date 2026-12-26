# Episode 26: Two libraries, two versions

Branch: `p3-ep26-two-libraries`  
Airflow 3.4.1 (official docker-compose). Every output in the video comes from our real runs (26 Dec 2026).

One step needs pandas 1. Airflow runs on Python 3.13, and pandas 1.5.3 can't be built there. So that step gets its own Python.

## Try it
1. Put `Dockerfile` next to your `docker-compose.yaml`.
2. In `docker-compose.yaml`, under `x-airflow-common`, put `#` before the `image:` line and remove `#` before `build: .`
3. Add a file `.dockerignore` with two lines: `logs` and `.env`. Then nothing private goes into the build.
4. `docker compose build` and then `docker compose up -d`
5. Copy the files in `dags` to your `dags` folder and start `old_library`.

You should see `Python 3.13` from the normal step, and `Python 3.11 ... pandas 1.5.3` from the others.

## The mistakes
- `mistakes/Dockerfile`: pandas 1 in Airflow's own Python. The build fails.
- `no_internet`: block the package site in the worker, then run it. Only the step from our image is green:
  `docker compose exec -u root airflow-worker bash -c 'echo "127.0.0.1 pypi.org files.pythonhosted.org" >> /etc/hosts'`
  To undo it: `docker compose up -d --force-recreate airflow-worker`

## Good to know
- Import the library inside the function, and pass in only simple values such as text and numbers.
- The log of `@task.external_python` can show `No module named 'pendulum'` in red. Airflow only asks if it is there. The step is green.

## Files
- `Dockerfile`, `dags/old_library.py`, `dags/no_internet.py`, `mistakes/Dockerfile`, `proof/results.txt`
