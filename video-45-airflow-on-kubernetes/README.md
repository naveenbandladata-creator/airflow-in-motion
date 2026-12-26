# Episode 45: Airflow on Kubernetes

Branch: `p4-ep45-airflow-on-kubernetes`  
Airflow 3.4.1, official Helm chart 1.22.0, a small Kubernetes (k3s v1.32.2) on one computer. All numbers are from our real runs (27 Dec 2026).

## Do this
1. Stop your other Airflow. Get a small Kubernetes: Docker Desktop has a switch in its settings, on Linux use k3s. Install `helm`.
2. Install Airflow:
```
helm repo add apache-airflow https://airflow.apache.org
helm install airflow apache-airflow/airflow -f values.yaml --wait
kubectl get pods
```
3. Open the screen in a second terminal, then go to http://localhost:8080. User `admin`, password `admin` (only for trying):
```
kubectl port-forward svc/airflow-api-server 8080:8080
```
4. Start the dag `five_steps` and watch: `kubectl get pods -w`. `watch_pods.sh` starts it and writes the time of every change.

## The mistake
`--wait` without the two `useHelmHooks: false` settings hangs for 5 minutes:
```
Error: INSTALLATION FAILED: context deadline exceeded
```
The pods wait for the database tables. The job that makes the tables waits for the pods. With the two settings, our install took 78 seconds (the images were already on the computer).

After a failed install: `helm uninstall airflow`, and delete the old data with `kubectl delete pvc --all` (this deletes ALL volumes in the namespace).

## What it costs
| The same dag, 5 steps of 5 seconds | Time |
|---|---|
| One pod per step (KubernetesExecutor) | 65 s |
| Normal Celery worker | 30 s |

When a pod is gone, its log is gone too. Turn on remote logs first (episode 40).

## Good to know
- The values file loads the dags from this branch. For your own repo change `repo`, `branch`, `ref` and `subPath`.
- The Postgres in the chart is for trying, not for a company.
- One computer can't show how a cluster gets smaller at night, so we don't show that.

## Your turn
Change five steps to ten, push, and count the pods.
