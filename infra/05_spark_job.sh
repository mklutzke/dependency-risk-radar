#!/usr/bin/env bash
# =====================================================================
# infra/05  Run a pipeline Spark job on GKE (cluster mode).
#   bash infra/05_spark_job.sh <name> -- <args for the script>
# Example, one month of Silver:
#   bash infra/05_spark_job.sh silver-201809 -- \
#     --bronze "gs://$BUCKET/bronze/gharchive/2018/09/*.json.gz" \
#     --manifest "gs://$BUCKET/bronze/gharchive/_manifest" \
#     --targets "gs://$BUCKET/ref/target_repos.csv" \
#     --out "gs://$BUCKET/silver"
# Timing comparison for the "performance considered" slide: same command
# with a different name and --no-prefilter appended.
#
# Sizing (override with env vars): 5 executors x 3 cores = 15 task slots,
# one per node; each executor pod requests 2.8 CPU / 8 GB so it fits on an
# e2-standard-4 next to the 0.5-CPU driver. Don't run landing Jobs at the
# same time, or executors wait for CPU.
# Other scripts: SPARK_SCRIPT=03_gold.py bash infra/05_spark_job.sh ...
# =====================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"
NAME=${1:?job name, lowercase letters, digits and dashes}
shift
[[ "${1:-}" == "--" ]] && shift
export IMAGE NAMESPACE PROJECT_ID EXECUTORS EXEC_CORES EXEC_REQ_CORES EXEC_MEM EXEC_OVERHEAD \
       DRIVER_MEM DRIVER_REQ_CORES SPARK_SCRIPT

kubectl -n "$NAMESPACE" delete job "$NAME" --ignore-not-found
kubectl -n "$NAMESPACE" delete pod "$NAME-driver" --ignore-not-found
python3 "$(dirname "$0")/k8s/make_job.py" spark "$NAME" -- "$@" | kubectl apply -f -

echo "Submitted. Spark UI while it runs:  kubectl -n $NAMESPACE port-forward pod/$NAME-driver 4040:4040"
wait_for_pod "$NAME"
kubectl -n "$NAMESPACE" logs -f "job/$NAME" | grep -E "phase|termination|exit code|Application" || true

echo
echo "Driver log (last 60 lines):"
kubectl -n "$NAMESPACE" logs "pod/$NAME-driver" --tail=60 || true

OUT=$(python3 - "$@" <<'EOF'
import sys
a = sys.argv[1:]
print(a[a.index("--out") + 1] if "--out" in a else "")
EOF
)
if [[ -n "$OUT" ]]; then
  echo
  echo "Checks ($OUT/_checks/$NAME):"
  gcloud storage cat "$OUT/_checks/$NAME/part-*" || echo "  (no checks file: the job failed before writing it; see the driver log)"
fi
