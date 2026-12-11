# Episode 32 (Phase 3, Ep 10): Project, IPL Platform v3

`dags/ipl_platform_v3.py`: one dag, 13 tasks, everything from Phase 3:

wait_for_files (S3KeySensor, deferrable, video 28) -> load_results (upsert, 28) -> checks (video 25) -> spark_toss_by_season (DockerOperator, 29) and dbt (Cosmos DbtTaskGroup, 27) side by side -> count_orange_cap (own operator, 31) -> approve_publish (ApprovalOperator, 31) -> publish (asset `ipl_platform_v3_published`).

Needs the files from earlier folders: `plugins/ipl_operators.py` (31), `dags/dbt/ipl` (27), `dags/spark_jobs/toss.py` (29), `docker-compose.stack.yaml` (29), the partner dag (28), and the Vault connections `ipl_s3` and `ipl_dbt`.

## The real run (v3_first, 2026-12-11)
- wait_for_files 128 s (the slow partner), load 74 files, both checks passed
- Spark 257 s, at the same time as the dbt models and tests
- approve_publish: `74 files loaded, 19 orange cap seasons. Publish?`
- **Not planned:** the whole workspace restarted while the run waited for approval. After the restart the approval was still waiting (Airflow keeps state in its database), but Vault in dev mode had lost every secret (it keeps them in memory). We ran `vault secrets enable -path=airflow kv-v2` and put the 4 secrets back.
- Approved in the UI; publish ran; the run took 1 h 51 min.
