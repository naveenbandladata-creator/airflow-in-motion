# Episode 9: All Green but Wrong: Catch Bad Data in Airflow (Checks + Email Alerts)

Video: https://youtu.be/C9VYeKOFOK4  
Branch: `ep09-checks-and-alerts`  
Airflow 3.4.1 (official docker-compose). Every output below comes from our real runs.

## Files
- `dags/ipl_report.py`: a `check_data` step that raises, and an email on failure (`SmtpNotifier`). On purpose: while `dags/EMPTY_MATCH` exists, the match file is treated as empty.
- `docker-compose.override.yaml`: adds Mailpit, a test inbox at http://localhost:8025
- Connection `smtp_default`: host `mailpit`, port 1025, SSL and TLS off

## What happened in our runs (20 Dec 2026)
- No check: every square green, `saved 0 rows`, no report
- Warning-only check: still green
- Real check: `ValueError: No batters found: the match file looks empty`, run failed, email arrived 11 s later
