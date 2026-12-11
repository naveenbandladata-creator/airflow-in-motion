# Episode 31 (Phase 3, Ep 9): Your own operator, and a human approval step

## Files
- `plugins/ipl_operators.py`: `TableRowCountOperator`. Put it in the `plugins` folder (it is on Python's path), then `from ipl_operators import TableRowCountOperator`.
- `dags/ipl_publish_with_approval.py`: count rows -> `ApprovalOperator` (standard provider, already in the image) -> publish.
- `mistakes/ipl_operators_no_template_fields.py`: the first version, without `template_fields`.

## What we saw (real, Airflow 3.4.0)
- Without `template_fields`: `syntax error at or near "{"  LINE 1: SELECT count(*) FROM {{ params.table }}`
- With it: `count_rows` found 19 rows; `approve_publish` went to `awaiting_input` with the body `count_rows found 19 rows in analytics.orange_cap.` It is listed under Browse > Required Actions.
- Approved in the UI (task page > Required Action): `chosen_options ['Approve']`, responded by Airflow Admin; `publish` ran.
- Rejected with the REST API:
  `PATCH /api/v2/dags/ipl_publish_with_approval/dagRuns/v3/taskInstances/approve_publish/-1/hitlDetails {"chosen_options": ["Reject"], "params_input": {}}`
  -> `approve_publish` success, `publish` skipped.
