# Episode 32: Start a dag from another app

Branch: `p3-ep32-rest-api`  
Airflow 3.4.1. Every output in the video comes from our real runs (26 Dec 2026).

## Try it
1. Make a user for the website, with its own role (episode 27). Choose your own password:
   `docker compose exec airflow-apiserver airflow users create -u website -f Web -l Site -e web@example.com -r User -p <your password>`
2. On your computer: `pip install requests`
3. Put the password in the terminal, not in the file.
   Mac and Linux: `export AIRFLOW_PW=...`   Windows PowerShell: `$env:AIRFLOW_PW="..."`
4. `python start_report.py`. You should see queued, running, success.
5. Run it again: `409`. One dag can't have two runs with the same date and time.
6. `python start_report.py 2026-05-31T10:00:00Z`: the match day is 30 May, a rest day.

## The errors
| Code | What we did | Fix |
|---|---|---|
| 404 | `/api/v1/dags` | Airflow 3 uses `/api/v2` |
| 401 | no token | ask `/auth/token` for one first. It works for 24 hours by default |
| 422 | no `logical_date` | send it, or send `null` for a run without a date |
| 409 | same date and time twice | nothing to fix, it protects you |

The full list of addresses is on your own Airflow: http://localhost:8080/docs
