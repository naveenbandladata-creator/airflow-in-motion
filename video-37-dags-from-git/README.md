# Episode 37: The old run used today's code (dags from Git)

Branch: `p4-ep37-dags-from-git`  
Airflow 3.4.1. Every number in the video comes from our real runs (27 Dec 2026).

## Try it
1. Put your dags in a small GitHub repo, in a folder `dags`. `repo-example` shows how it looks. All your dags and `ipl_common.py` must be there, because this setting replaces the `dags` folder.
2. Add one line to `.env`, with single quotes around the value, then `docker compose up -d`:

```
AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[{"name": "ipl", "classpath": "airflow.providers.git.bundles.git.GitDagBundle", "kwargs": {"repo_url": "https://github.com/you/ipl-dags.git", "tracking_ref": "main", "subdir": "dags"}}]'
```

3. Run `weekly_report`. Change the SQL, push, and wait until Airflow has seen it (every 5 minutes by default).
4. Clear the old run: it uses its old code. Tick "Run with latest bundle version" and it uses the new code.

A private repo also needs a Git connection: add `"git_conn_id": "..."` to `kwargs`. In our lab the repo was a folder on the same computer, so we did not test a private GitHub repo.

## Which code did a run use?
Open the run, tab Details, and take the first line "Bundle Version". Then: `git show <that number>:dags/weekly_report.py`  
The Code tab, and the box "Dag Version(s)" below, showed the newest commit in our test, even for the old run. We had changed only a text, so the dag version stayed v2.

## A test on every push
`repo-example/.github/workflows/tests.yml` builds the image and checks that every dag loads. The test file ran in our lab: 1 passed with good code, 1 failed with a broken import. We did not run the workflow on GitHub itself. Make the check required in the GitHub settings, or a broken change can still be merged.
