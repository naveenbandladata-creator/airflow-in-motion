# Episode 22 (Phase 2, Ep 11): Errors Clinic 2

15 real errors we hit while making Phase 2, on Airflow 3.4.0. Each one is in the folder of the episode where it happened (`mistakes/` and `proof/`).

| # | Error | Cause | Fix | Where |
|---|---|---|---|---|
| 1 | `ModuleNotFoundError: No module named 'airflow.providers.postgres.operators'` | an Airflow 2 tutorial: `PostgresOperator` is gone | `SQLExecuteQueryOperator` from `airflow.providers.common.sql.operators.sql` | [video 12](../video-12-operators-providers-hooks) |
| 2 | `AttributeError: 'Cursor' object has no attribute 'copy_expert'` | psycopg 3 | `with cur.copy("COPY ... FROM STDIN") as copy: copy.write(data)` | [video 12](../video-12-operators-providers-hooks) |
| 3 | `AirflowDagDuplicatedIdException` | importing one dag file from another | shared code in `ipl_lib/` (no dag inside) | [video 12](../video-12-operators-providers-hooks) |
| 4 | `ValueError: expand() got an unexpected type 'int' for keyword argument 'top_n'` | a single value in `expand` | `.partial(top_n=1).expand(season=[...])` | [video 15](../video-15-dynamic-task-mapping) |
| 5 | `UndefinedError: 'ds' is undefined` | a run with no logical date (CLI or API) | `{{ dag_run.run_after \| ds }}` | [video 13](../video-13-templating-params-variables) |
| 6 | `400 Invalid input for param season: '2008' is not one of [...]` | Cricsheet labels 2008 as `2007/08` | use the labels in the data; the param list did its job | [video 13](../video-13-templating-params-variables) |
| 7 | `notify: skipped`, run: success | default rule `all_success` after a branch | `trigger_rule="none_failed_min_one_success"` | [video 14](../video-14-branching-trigger-rules) |
| 8 | `list_files: Returned value was: []`, `load_match [1]` skipped | `list_files` not after the sensor | `wait >> tables >> files` | [video 21](../video-21-project-ipl-platform-v2) |
| 9 | `announce: 0 match file(s) loaded` (2 were loaded) | the mapped task returned `None` | return a value | [video 21](../video-21-project-ipl-platform-v2) |
| 10 | `Waiting for dag run to complete execution ...` every 10 s | the dag it started was paused | unpause it (new dags start paused) | [video 16](../video-16-task-groups-dag-to-dag) |
| 11 | ``The conn_id `fs_default` isn't defined`` | `FileSensor` needs a connection | `airflow connections add fs_default --conn-type fs --conn-extra '{"path": "/"}'` | [video 17](../video-17-sensors-deferrable) |
| 12 | `AirflowSensorTimeout: Sensor has timed out` | the file never came (default timeout: 7 days) | `timeout=...`, or `soft_fail=True` | [video 17](../video-17-sensors-deferrable) |
| 13 | `AirflowTaskTimeout: Timeout, PID: 413` | a task waited for a server that never answered | `execution_timeout` (default: no limit) | [video 20](../video-20-best-practices) |
| 14 | the dag never runs, no error | `Asset("ipl-balls")` vs `Asset("ipl_balls")` | define assets once, import them | [video 18](../video-18-assets) |
| 15 | Prasidh Krishna 26 wickets (official: 25) | run outs counted for the bowler | `if kind in BOWLER_WICKETS:` + a unit test | [video 19](../video-19-dag-test-unit-tests) |

## Three more questions (Phase 1 gave you three)
1. Did the run say success too easily? Look for skipped tasks, empty lists, a count of zero.
2. Is something waiting with no time limit? A paused dag, a sensor, a hung task.
3. Does the number match a known answer? The official table, a unit test.
