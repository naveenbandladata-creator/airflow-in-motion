# Episode 34: Ask a human before publishing

Branch: `p3-ep34-approval`  
Airflow 3.4.1. Every output in the video comes from our real runs (26 Dec 2026).

## Try it
1. Copy `dags/ipl_match.py`. New in it: `top_scores` and `ask_priya` (an `ApprovalOperator`).
2. Send a message for a match day (episode 33): `./send_match.sh 2026-05-16`
3. Open the run, click `ask_priya`, tab "Required Action". You should see the question with two buttons.
4. Reject once and approve once. After Reject, `data_ready` is skipped, the run is not red, and no email goes out.

## The wrong score
`make_typo.py` changes our copy of the match file: 82 becomes 28 for one batter. Every check stays green.

```
docker compose cp make_typo.py airflow-worker:/tmp/make_typo.py
docker compose exec airflow-worker python /tmp/make_typo.py
```

To get the right file back: `docker compose exec airflow-worker rm /tmp/ipl_json.zip` and run the dag again.

## Good to know
- A Viewer gets 403. The role User may answer.
- No answer within the time limit: the default counts, here "Reject".
- We ask after the rows are saved, so the table can still hold the wrong number until the next good run. Only the report is stopped.
- On a rest day there is no question.
