# Airflow in Motion

Code and real outputs for the **Airflow in Motion** video series on the [Data In Motion](https://www.youtube.com/@DataInMotionYT) YouTube channel.

One story runs through the series: Priya automates a daily IPL cricket report with Apache Airflow 3, and every episode fixes one real problem. Nothing is faked: every run, number and error in the videos and in these folders comes from a real Airflow 3.4.1 lab.

## Who this is for
You know basic Python and SQL and can type commands in a terminal. You don't need to know Airflow, Docker or Postgres.

## How to follow along
Every episode has its own folder and its own branch with the exact state shown in that episode:

```bash
git clone https://github.com/naveenbandladata-creator/airflow-in-motion.git
cd airflow-in-motion
git checkout ep13-any-date     # the branch for episode 13
```

Each `video-NN-*` folder has a `README.md` with the commands and what happened in our runs, plus:
- `dags/` - the dag from the episode (copy it into your Airflow `dags/` folder)
- `mistakes/` - the broken version we ran on purpose, to show the real error
- `tests/` - tests from Ep 10 on
- `proof/` - real output from our runs

Data: [Cricsheet](https://cricsheet.org) IPL match files, Open Data Commons Attribution License.

## Phase 1: from zero to a working pipeline (Ep 1-11)
## Phase 2: write dags like a pro (Ep 12-23)

| # | Episode | Branch |
|---|---|---|
| 1 | [Install Apache Airflow 3 with Docker, Step by Step](https://youtu.be/vBHbk0Dxnd8) | `ep01-install` |
| 2 | [What Is Apache Airflow? Explained with One Morning Routine](https://youtu.be/Rpd_1mflaWE) | `ep02-what-is-airflow` |
| 3 | [Your First Airflow DAG: Turn a Python Script into a Dag](https://youtu.be/pIHyg9feT-U) | `ep03-first-dag` |
| 4 | [Airflow UI Explained: Find Any Error in 4 Clicks](https://youtu.be/R93b3xSNGSA) | `ep04-airflow-screen` |
| 5 | [Why Didn't My Airflow Dag Run at 6 AM? Time Zones and UTC](https://youtu.be/MpMeuJnd5gw) | `ep05-time-zones` |
| 6 | [Download Real IPL Data with Airflow (and the Top-Level Code Trap)](https://youtu.be/6IW9hCT78UI) | `ep06-download-ipl` |
| 7 | [Save Airflow Results to Postgres: Connections and Upsert](https://youtu.be/nJ11ifrkDGo) | `ep07-save-to-postgres` |
| 8 | [Airflow Clear, Retries and Backfill: Re-Run Only What Failed](https://youtu.be/PFr9a5gQ91M) | `ep08-retries-clear-backfill` |
| 9 | [All Green but Wrong: Catch Bad Data in Airflow (Checks + Email Alerts)](https://youtu.be/C9VYeKOFOK4) | `ep09-checks-and-alerts` |
| 10 | [Test Airflow Dags Before They Break: dag.test() and pytest](https://youtu.be/A8ixT9ilxXA) | `ep10-test-dags` |
| 11 | [Airflow Project for Beginners: Real IPL Pipeline + 8 Errors You Will Hit](https://youtu.be/l5MkdZGs2sQ) | `ep11-phase1-project` |
| 12 | [Airflow Operators vs Hooks: Let the Dag Create the Table](https://youtu.be/wCMWAjQ1NQY) | `ep12-operators-hooks` |
| 13 | [Airflow Templates and the Run Date: Process Any Date with {{ ds }}](https://youtu.be/K7MoVX_RvWU) | `ep13-any-date` |
| 14 | [Airflow Branching and Trigger Rules: Handle Days With No Data](https://youtu.be/BPjzNJozoEs) | `ep14-rest-day-branch` |
| 15 | [Airflow Variables and Params: Change Settings Without Editing Code](https://youtu.be/FsydrCZXP8c) | `ep15-variables-params` |
| 16 | [Airflow Dynamic Task Mapping: expand() Explained with Real IPL Data](https://youtu.be/LuVgqMgRFBI) | `ep16-season-mapping` |
| 17 | [Airflow Task Groups: Clean Up a Messy Dag (and the Branch Error)](https://youtu.be/J5UiYlH30eo) | `ep17-task-groups` |
| 18 | [Airflow Setup and Teardown: Clean Up Without Hiding Failures](https://youtu.be/OnGabc7ospc) | `ep18-setup-teardown` |
| 19 | [Airflow Sensors: Wait for a File (and the 7-Day Timeout Trap)](https://youtu.be/poN8scLpCGA) | `ep19-file-sensor` |
| 20 | [Airflow Deferrable Sensors, Pools and the Triggerer Explained](https://youtu.be/rw2RgwIPlho) | `ep20-deferrable-pools` |
| 21 | [Airflow Assets: Start a Dag When the Data Is Ready (Not at 7 AM)](https://youtu.be/2Qt5wf_jWuo) | `ep21-assets` |
| 22 | [Airflow Deadline Alerts: Know When a Dag Is Late (sla Is Gone)](https://youtu.be/e691mw89IeM) | `ep22-deadline-alert` |
| 23 | [Airflow Project + 12 Real Errors and Their Fixes (Errors Clinic)](https://youtu.be/W5b7tR8Orc8) | `ep23-phase2-project` |

## Phase 3: connect real tools (Ep 24 onwards, in progress)

| # | Episode | Branch |
|---|---|---|
| 24 | [Airflow Connections: Is Your Password Safe? Move It to Vault](https://youtu.be/3r5V5crCYsM) | `p3-ep24-secrets` |
| 25 | [All Green, but the Data Is Wrong: Airflow SQL Checks](https://youtu.be/JWCBfMGFvH8) | `p3-ep25-sql-checks` |

The `team-project` folder belongs to the Git & GitHub in Motion series.
Use the branch names in this table. Other `ep15-*` to `ep33-*` branches are from the first version of this series; the ones from Ep 24 on will be replaced as new episodes come out.
