# Episode 38: Ten dags from one file

Branch: `p4-ep38-dynamic-dags`  
Airflow 3.4.1. Every screen in the video comes from our real runs (27 Dec 2026).

## Try it
1. Copy the files in `dags` to your dags (or to your Git repo from episode 37). `.airflowignore` also has the line `ipl_dbt` from episode 28.
2. You should see ten dags, `fan_mail_csk` to `fan_mail_srh`, and no import error.
3. Add a team: one new line in `teams.json`. Don't touch the Python file.

## The mistake
`mistakes/fan_mail_from_database.py` reads the teams from our database at the top of the file. It needs a table:

```
create table fan_lists(short text primary key, emails text);
insert into fan_lists values ('csk','csk@example.com'),('mi','mi@example.com');
```

Airflow reads the file about every 30 seconds, so it asks the database all day. With a wrong password, all ten dags disappear.

## Good to know
- Two dags with the same `dag_id`: one hides the other. Keep the team name in the id.
- Airflow opens a Python file when it finds the words "airflow" and "dag" in it. `check_dag.py` is our helper, not a dag, so `.airflowignore` hides it.
