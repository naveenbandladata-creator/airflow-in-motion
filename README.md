# Airflow in Motion

Code, exercises and proof screenshots for the **Airflow in Motion** video series on the [Data In Motion](https://www.youtube.com/@DataInMotionYT) YouTube channel.

The series takes you from "what is Airflow?" to a working, tested pipeline, then into the topics daily users run into: sensors, branching, dynamic task mapping, executors, warehouses and more. Version used: **Apache Airflow 3.4.0**.

## Who this is for
- You know basic Python and basic SQL, and you can type commands in a terminal.
- You do not need to know Airflow, Docker or Postgres. The first videos explain them.

## How to follow along
Every video has its own folder, and its own branch that keeps the exact state shown in that video:

```bash
git clone https://github.com/naveenbandladata-creator/airflow-in-motion.git
cd airflow-in-motion
git checkout ep01-install     # the branch for video 1
```

Each `video-NN-*` folder has a `README.md` with the commands from the video, copy-paste ready, and what happened in our real runs. Depending on the video it also has:
- `dags/` - the dags used in the video
- `mistakes/` - broken versions we ran on purpose, to show the real error
- `tests/` - small test dags (switch them off after use)
- `proof/` - real output from our runs: logs, query results, screenshots

The dag tests run on GitHub Actions on every push (`.github/workflows/test-dags.yml`).

Numbers in the videos come from these runs ("in our test"), on a small cloud machine, so your timings will differ.

## Videos (Phase 1: beginner)
| # | Video | Branch |
|---|---|---|
| 1 | Install Apache Airflow 3 (Docker) | `ep01-install` |
| 2 | What is Airflow | `ep02-what-is-airflow` |
| 3 | Your first dag, from an empty file | `ep03-first-dag` |
| 4 | Tour of the Airflow UI | `ep04-ui-tour` |
| 5 | Schedules | `ep05-schedules` |
| 6 | IPL pipeline, part 1: download | `ep06-ipl-part1` |
| 7 | IPL pipeline, part 2: load into Postgres and check | `ep07-ipl-part2` |
| 8 | Retries, Clear and backfill | `ep08-retries-backfills` |
| 9 | Alerts, data checks and tests | `ep09-alerts-checks-tests` |
| 10 | Put it on your resume + interview questions | (no code) |
| 11 | Errors Clinic: 15 real errors | `ep11-errors-clinic` |

## Videos (Phase 2: write dags like a pro)
| # | Video | Branch |
|---|---|---|
| 12 | Operators, providers and hooks (295,732 IPL balls into Postgres) | `ep12-operators-providers-hooks` |
| 13 | Templating, params and variables | `ep13-templating-params-variables` |
| 14 | Branching and trigger rules | `ep14-branching-trigger-rules` |
| 15 | Dynamic task mapping (one task, 19 IPL seasons) | `ep15-dynamic-task-mapping` |
| 16 | Task groups, and one dag starting another | `ep16-task-groups-dag-to-dag` |
| 17 | Sensors and deferrable tasks | `ep17-sensors-deferrable` |
| 18 | Assets: run a dag when its data is ready | `ep18-assets` |
| 19 | Debugging with dag.test() and unit tests | `ep19-dag-test-unit-tests` |
| 20 | Best practices that keep Airflow fast | `ep20-best-practices` |
| 21 | Project: IPL Platform v2 (replay the 2026 playoffs) | `ep21-project-ipl-platform-v2` |
| 22 | Errors Clinic 2: 15 real Phase 2 errors | `ep22-errors-clinic-2` |

## Videos (Phase 3: Airflow in the real data stack)
| # | Video | Branch |
|---|---|---|
| 23 | Secrets done properly: masking, Fernet and Vault | `ep23-secrets-vault` |
| 24 | Airflow for teams: roles and per-dag access | `ep24-teams-rbac` |
| 25 | Data quality checks before anyone sees the numbers | `ep25-data-quality` |
| 26 | Python isolation: virtualenv, external_python, docker | `ep26-python-isolation` |
| 27 | dbt with Cosmos: every model becomes a task | `ep27-dbt-cosmos` |
| 28 | Files to the warehouse through S3 storage | `ep28-files-to-warehouse` |
| 29 | Spark from Airflow (DockerOperator) | `ep29-spark-from-airflow` |
| 30 | The REST API: trigger, wait, read | `ep30-rest-api` |
| 31 | Your own operator and a human approval step | `ep31-operators-approval` |
| 32 | Project: IPL Platform v3 | `ep32-ipl-platform-v3` |
| 33 | Errors Clinic 3: 15 real Phase 3 errors | `ep33-errors-clinic-3` |

## Notes
- Airflow runs here through the **official Docker Compose file** from the Airflow docs. The docs say it is for learning and exploration, not for production.
- Public sample data used later in the series (IPL ball-by-ball data) comes from [Cricsheet](https://cricsheet.org). Check their terms and credit them if you reuse the data.
- Windows: the Airflow commands run inside Docker, so most steps are the same. Where a terminal command differs on Windows, the video folder says whether we tested it. We could not test Windows ourselves for Video 1.
