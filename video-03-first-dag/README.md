# Episode 3: Write your first dag from an empty file

`dags/cricket_scores.py`: three tasks, `get_scores` -> `find_top_scorer` -> `announce`.

## Try it
Needs the setup from Episode 1.
1. Copy `dags/cricket_scores.py` into your Airflow `dags` folder.
2. Make Airflow read it now instead of waiting up to 5 minutes:
   `docker compose exec airflow-dag-processor airflow dags reserialize` (15 s in our test)
3. Test it from the terminal:
   `docker compose exec airflow-scheduler airflow dags test cricket_scores`
   Expect `Top scorer today: Kohli with 82 runs` and `Dag run in success state` (16 s in our test, full output in `proof/`).
4. Or switch it on in the screen and press Trigger.

## The 2 mistakes (both reproduced on Airflow 3.4.0)
| File | What happens |
|---|---|
| `mistakes/mistake1_no_last_line.py` | The dag never appears in the list, and `airflow dags list-import-errors` says `No data found`. Fix: add `cricket_scores()` at the end. |
| `mistakes/mistake2_typo_taks.py` | Red badge next to the dag count. `ImportError: cannot import name 'taks' from 'airflow.sdk'`, line 2. Screenshot: `proof/01_import_error_taks.png` |

Do not copy the `mistakes` files into your dags folder unless you want to see the errors.
