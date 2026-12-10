# Episode 13 (Phase 2, Ep 2): Templating, params and variables

One dag, any IPL season: choose it in the Trigger form.
Needs Episode 12 (the `deliveries` table with the `super_over` column) and the `matches` table from Episode 7.

## Files
- `dags/ipl_season_report.py`: params `season` (a list of the real season labels) and `top_n` (1 to 20), templates in a BashOperator and in SQL parameters, a Variable for the report title
- `mistakes/ipl_season_report_ds.py`: uses `{{ ds }}`, which fails for runs with no logical date
- `proof/`: real outputs and the `{{ ds }}` test

## What we found (Airflow 3.4.0)
| Thing | Result |
|---|---|
| `{{ ds }}`, run from the Trigger form | works (the form fills in a logical date) |
| `{{ ds }}`, run with `airflow dags trigger` or the REST API without a date | `UndefinedError: 'ds' is undefined` |
| `{{ dag_run.run_after \| ds }}` | works for every run |
| `"{{ params.season }}"` inside your function body | printed as it is, not filled in |
| the same passed as an argument: `report(rows, season="{{ params.season }}")` | filled in |
| season `"2008"` (not in the list) | refused before the run starts: 400 `Invalid input for param season` |
| Cricsheet season labels | 2008 = `2007/08`, 2010 = `2009/10`, 2020 = `2020/21` |

Set the variable: `airflow variables set ipl_report_title "Orange Cap race"` (or Admin, Variables in the UI).

In SQL, pass values as parameters (`%(season)s` and `parameters={...}`) instead of pasting them into the query text. `sql` and `parameters` are both template fields of `SQLExecuteQueryOperator`.

Data: [Cricsheet](https://cricsheet.org), ODC-By licence.
