# Episode 27: Who can do what

Branch: `p3-ep27-roles`  
Airflow 3.4.1 (official docker-compose, FAB auth manager). Every screen in the video comes from our real runs (26 Dec 2026).

A new person can look at every dag and break nothing.

## Try it
Run the commands in the container: put `docker compose exec airflow-apiserver` before each one.

1. Make Arjun a Viewer:
   `airflow users create -u arjun -f Arjun -l Intern -e arjun@example.com -r Viewer -p arjun-lab`
2. If he already has the role User, swap it. Both commands are needed:
   `airflow users add-role -u arjun -r Viewer`
   `airflow users remove-role -u arjun -r User`
3. Log in as Arjun in a private window and click the red bin. You should see: Access Denied.

## One dag for one team
1. `airflow roles create Analyst`
2. Copy `dags/scorer_file.py`. It has `access_control` for the role Analyst.
3. The screen also reads runs and steps. Without this command, it says "403 Forbidden, No Dags found":
   `airflow roles add-perms Analyst -a can_read -r "DAG Runs" "DAG Versions" "DAG Warnings" "Task Instances" "Task Logs" "HITL Detail" "DAG Code"`
4. `airflow roles add-perms Analyst -a menu_access -r "DAGs"`
5. Make a user with the role Analyst. That person sees `scorer_file` and no other dag.

Airflow keeps a user in memory for 30 seconds. Wait a moment after you change a role.

## Remember
- The role User may delete dags. A deleted dag comes back from its file, but switched off and without its old runs.
- `can_edit` on a dag allows starting it and switching it off, but not deleting it.
- Example passwords here are for a lab only.
