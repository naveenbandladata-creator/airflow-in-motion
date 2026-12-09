# Episode 4: Tour of the Airflow screen (Airflow 3.4)

A cheat sheet of the screen, using the `cricket_scores` dag from Episode 3. All screenshots in `proof/` are from our real Airflow 3.4.0.

## Colours of a task box
| Colour | State | Meaning |
|---|---|---|
| green | success | it worked |
| light blue | running | working on it right now |
| orange | up_for_retry | failed, Airflow will try again |
| red | failed | failed, no tries left |
| grey, empty circle | no status | not started yet |

## The 10 things
1. **Colours** (above).
2. **Home**: Stats (failed / running / active dags), Health (MetaDatabase, Scheduler, Triggerer, Dag Processor), run history for the last 24 hours.
3. **Dags list**: search, the on/off switch, the play button (Trigger), run-count badges.
4. **Grid** (inside a dag): each column is one run, each row is one task, the bar is how long the run took.
5. **Graph, Code, Runs** tabs.
6. **A task**: its log, Task Tries (when it ran more than once), XCom (what it returned).
7. **Mark Task Instance as...**: set success or failed by hand. **Clear** (Shift+C): forget the result and run it again.
   In our test: `announce` marked failed, then cleared, then ran again as try 2 (success). See `proof/t_15` to `t_19`.
8. **Browse** menu: Dag Runs, Task Instances, XComs, Audit Log for all dags. **Admin** menu: Variables, Pools, Providers, Plugins, Connections, Config.
9. **Delete Dag** (the bin): leave it alone while learning; it wipes the dag's history from Airflow.
10. **Reparse Dag**: makes Airflow read your file again now (the button version of `airflow dags reserialize` from Episode 3).
