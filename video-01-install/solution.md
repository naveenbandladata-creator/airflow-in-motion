# Solution

In our test run the `extract` log ended with:

    Done. Returned value was: {'1001': 301.27, '1002': 433.21, '1003': 502.22}

Your numbers will differ, because the tutorial DAG generates random order amounts.
What must match: the run ends in **Success** and all three tasks (extract, transform, load) are green.
If it does not, see troubleshooting.md.
