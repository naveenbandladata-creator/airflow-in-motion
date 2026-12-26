# Episode 47: 10 Airflow interview questions

Branch: `p4-ep47-interview-questions`

Say your answer aloud before you open it.

<details><summary>1. A dag did not run. What do you check?</summary>Is it paused? Is there an import error? Are the scheduler and the dag processor alive? Is the time zone right? Is an older run still working? (Ep 5, 36)</details>
<details><summary>2. Scheduled or queued: what is the difference?</summary>Scheduled: a limit holds it back, for example a full pool. Queued: it waits for a worker. (Ep 20, 39)</details>
<details><summary>3. How do you make a second run safe?</summary>Read one fixed day, load into a staging table, write with an upsert. (Ep 7, 13, 18)</details>
<details><summary>4. 2 GB between two steps. How?</summary>Write it to the storage and return the address. Not through XCom. (Ep 30)</details>
<details><summary>5. Where do passwords live?</summary>In a secrets backend, asked for inside the step. (Ep 24)</details>
<details><summary>6. A message started a run. What is its logical date?</summary>It has none. Take the date from the message. (Ep 21, 33)</details>
<details><summary>7. All green, but the numbers are wrong. What now?</summary>Check the new rows in staging, before they reach the real table. Let each check fail once. (Ep 9, 25)</details>
<details><summary>8. Celery or Kubernetes?</summary>Many short steps: Celery. Own tools per step, or big jumps in work: Kubernetes. Our test: 30 s against 65 s. (Ep 39, 45)</details>
<details><summary>9. How do dags go live?</summary>Git, a test before the merge, and Airflow reads from Git. (Ep 37)</details>
<details><summary>10. How do you move from Airflow 2 to 3?</summary>Backup, checker, search by hand, practise on a copy, look at the dates, then the real one. (Ep 44)</details>

Never did it at work? Say "I did this in a project". That is true if you built it with us.
