# Episode 30: Pass the address, not the data

Branch: `p3-ep30-xcom-address`  
Airflow 3.4.1, s3fs 2026.9.0. Every number in the video comes from our real runs (26 Dec 2026).

A returned value (XCom) is kept in Airflow's own database. Write big data to storage and return only the path.

## Try it
1. Build with this `Dockerfile` (one new line: `s3fs`). Without it you get "Install s3fs to access S3".
2. The dags read the 2026 matches from the storage of episode 29. Run `partner_sends` once first.
3. Start `big_return` and `small_return`. Look at the XCom tab of `collect_balls` in both.

## The safety net
Add three lines to `.env`, then `docker compose up -d` (a plain restart does not read `.env` again):

```
AIRFLOW__CORE__XCOM_BACKEND=airflow.providers.common.io.xcom.backend.XComObjectStorageBackend
AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_PATH=s3://ipl_s3@ipl/xcom
AIRFLOW__COMMON_IO__XCOM_OBJECTSTORAGE_THRESHOLD=100000
```

Without the third line the limit is -1, which means "always the database", so nothing changes. The number is a size in bytes.

## See it in the database
In Airflow 3.4.1 the table is named `xcom_v2`:

```
select t.dag_id, t.task_id, length(x.value::text) as letters
from xcom_v2 x join task_instance t on t.id = x.task_instance_id
order by x.timestamp desc limit 5;
```
