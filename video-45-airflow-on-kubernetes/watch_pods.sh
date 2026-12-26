# triggers five_steps and writes every pod change with the seconds since the trigger
S=$(kubectl get pods -o name | grep scheduler); kubectl exec $S -c scheduler -- airflow dags unpause five_steps >/dev/null 2>&1
kubectl exec $S -c scheduler -- airflow dags trigger five_steps >/dev/null 2>&1; T0=$(date +%s); date -u +%T; prev=""
for i in $(seq 170); do now=$(kubectl get pods --no-headers | grep five | awk '{print $1,$2,$3}'); [ "$now" != "$prev" ] && echo "t+$(( $(date +%s)-T0 ))s | $(echo $now | tr '\n' ' ')"; prev="$now"; sleep 0.7; done
kubectl exec $S -c scheduler -- airflow dags list-runs five_steps 2>/dev/null | tail -2
