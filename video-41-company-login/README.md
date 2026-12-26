# Episode 41: Company login (SSO with Keycloak)

Branch: `p4-ep41-company-login`  
Airflow 3.4.1 with the FAB auth manager, Keycloak 26.4. Every screen in the video comes from our real runs (27 Dec 2026).

## Try it
1. In `.env`, choose your own values:
   ```
   KEYCLOAK_ADMIN_PW=...
   AIRFLOW_LOGIN_KEY=...
   AIRFLOW__FAB__CONFIG_FILE=/opt/airflow/config/webserver_config.py
   ```
2. Copy `keycloak.yaml` and the folder `keycloak`, and put `config/webserver_config.py` into your `config` folder. The login library (Authlib) is already in the official image.
3. Add `keycloak.yaml` to your start command, then `docker compose ... up -d`.
4. Open http://localhost:8080 and click "Sign In with keycloak". The practice people are priya, ravi and arjun. The password is the name plus `-company`.

## See the mistake
Remove the line `"data-interns": ["Viewer"]` from `webserver_config.py`, restart the API server (`docker compose restart airflow-apiserver`) and log in as arjun: 403, no dags.

## In Keycloak (http://localhost:8180, user admin)
Choose the realm "ipl" first.
- Close an account: Users, ravi, switch "Enabled" off.
- Move a person: Users, arjun, tab Groups.

## Good to know
- Two addresses are on purpose: your browser opens `localhost:8180`, Airflow inside Docker calls `keycloak:8080`.
- The return address of Airflow 3 is `http://<your airflow>/auth/oauth-authorized/keycloak`. A company login usually wants this exact address.
- Closing an account stops new logins. A window that is already open went on working in our test. The pass is valid for up to 24 hours. If it is urgent, also deactivate the person in Airflow (Security, List Users).
- Passwords stop working for scripts too (episode 32 gets 401).
- Before you do this at work, put yourself into the admin group first, and test with one group.
- This Keycloak runs in practice mode. Don't use it like this in a company.
