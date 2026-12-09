#!/usr/bin/env bash
# =====================================================================
# infra/00  Show the quotas that limit the GKE cluster. Read-only; safe to rerun.
#   export PROJECT_ID=<your-project-id>
#   bash infra/00_quota_check.sh
# GKE nodes use the regional CPUS quota (E2 machines) and CPUS_ALL_REGIONS.
# =====================================================================
set -uo pipefail
: "${PROJECT_ID:?set PROJECT_ID}"
REGION=${REGION:-us-central1}

gcloud services enable compute.googleapis.com --project "$PROJECT_ID"

show() {  # read gcloud JSON on stdin, print the quotas we care about
  python3 -c '
import json, sys
keep = set(sys.argv[1].split(","))
quotas = json.load(sys.stdin).get("quotas", [])
rows = [q for q in quotas if q["metric"] in keep]
if not rows:
    print("  (no matching quotas returned; metrics seen:", ", ".join(sorted(q["metric"] for q in quotas)[:15]), ")")
for q in sorted(rows, key=lambda q: q["metric"]):
    print("  %-24s limit %8.0f   in use %6.0f" % (q["metric"], q["limit"], q["usage"]))
' "$1"
}

echo "Region $REGION:"
gcloud compute regions describe "$REGION" --project "$PROJECT_ID" --format=json \
  | show "CPUS,E2_CPUS,N2_CPUS,PREEMPTIBLE_CPUS,SSD_TOTAL_GB,DISKS_TOTAL_GB,IN_USE_ADDRESSES"
echo "Project (all regions):"
gcloud compute project-info describe --project "$PROJECT_ID" --format=json \
  | show "CPUS_ALL_REGIONS,GPUS_ALL_REGIONS"
