from datetime import datetime
from airflow.sdk import dag, task

OLD = ["pandas==1.5.3", "numpy<2"]


@task
def normal_step():
    import sys
    print("normal step: Python", sys.version.split()[0])


@task.virtualenv(python_version="3.11", requirements=OLD)
def new_folder_every_run():
    import sys
    import pandas
    print("new folder: Python", sys.version.split()[0], "pandas", pandas.__version__)


@task.virtualenv(python_version="3.11", requirements=OLD, venv_cache_path="/opt/airflow/venvs")
def keep_the_folder():
    import sys
    import pandas
    print("kept folder: Python", sys.version.split()[0], "pandas", pandas.__version__)


@task.external_python(python="/opt/airflow/old_venv/bin/python",
                      expect_airflow=False, expect_pendulum=False)
def inside_the_image():
    import sys
    import pandas
    print("in the image: Python", sys.version.split()[0], "pandas", pandas.__version__)


@dag(schedule=None, start_date=datetime(2026, 1, 1), catchup=False)
def old_library():
    normal_step() >> new_folder_every_run() >> keep_the_folder() >> inside_the_image()


old_library()
