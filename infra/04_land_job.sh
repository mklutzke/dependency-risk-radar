#!/usr/bin/env bash
# =====================================================================
# infra/04  Land a date range of GH Archive hours into Bronze, as a Job on
# the cluster (downloads go straight to GCS; nothing through your laptop).
#   bash infra/04_land_job.sh 2015-01-01 2015-12-31 [workers]
# Run one Job per year in parallel if you like; each requests 1 CPU.
# Safe to rerun: hours already in a manifest are skipped.
# =====================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"
START=${1:?start date YYYY-MM-DD}; END=${2:?end date YYYY-MM-DD}; WORKERS=${3:-16}
NAME="land-${START//-/}-${END//-/}"
export IMAGE NAMESPACE PROJECT_ID

kubectl -n "$NAMESPACE" delete job "$NAME" --ignore-not-found
python3 "$(dirname "$0")/k8s/make_job.py" land "$NAME" -- \
  --start "$START" --end "$END" --workers "$WORKERS" \
  --dest "gs://$BUCKET/bronze/gharchive" \
  | kubectl apply -f -

echo "Following logs (Ctrl-C stops following, not the Job):"
wait_for_pod "$NAME"
kubectl -n "$NAMESPACE" logs -f "job/$NAME"
