import pendulum
from airflow.sdk import dag
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

LAB = "/home/claude/lab"        # the folder on YOUR computer (run: pwd)
NETWORK = "lab_default"         # the network of your lab (run: docker network ls)


@dag(schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"), catchup=False)
def ipl_history_spark():
    DockerOperator(
        task_id="rank_all_seasons",
        image="apache/spark:4.0.1",
        command="/opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 "
                "--packages org.postgresql:postgresql:42.7.4 /jobs/rank.py",
        environment={"DB_USER": "{{ conn.ipl_db.login }}", "DB_PASSWORD": "{{ conn.ipl_db.password }}"},
        network_mode=NETWORK,
        mount_tmp_dir=False,
        mem_limit="2g",
        auto_remove="success",
        mounts=[
            Mount(source=f"{LAB}/jobs", target="/jobs", type="bind"),
            Mount(source=f"{LAB}/balls", target="/balls", type="bind"),
        ],
    )


ipl_history_spark()
