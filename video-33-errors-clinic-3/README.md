# Episode 33 (Phase 3, Ep 11): Errors Clinic 3, 15 real errors

Every error happened while making Phase 3 on Airflow 3.4.0. The full message, cause and fix are in the episode folder named after each one.

1. docker pull minio/minio: pull access denied (episode 28)
2. Permission denied: '/opt/dbt_venv' (episode 27)
3. The password "airflow" printed in task logs (episode 23)
4. password authentication failed after a rotation (episode 23)
5. Vault dev mode: every secret gone after a restart (episode 32)
6. DagAccessControlValidationError (episode 24)
7. The dags page returns 403 (episode 24)
8. A null check that failed on correct data: 9 washed-out matches (episode 25)
9. A wildcard sensor that loaded 10 of 74 files (episode 28)
10. dbt: permission denied for schema analytics (episode 27)
11. bind source path does not exist (episode 29)
12. KeyError: 'HOST_PROJECT_DIR' in the dag processor (episode 29)
13. Spark could not write, and a user with no name broke Java (episode 29)
14. 422: logical_date Field required (episode 30)
15. syntax error at or near "{" from a missing template_fields (episode 31)

Three questions: who is this running as? Where does it live, and does it survive a restart? Is the data complete before I use it?
