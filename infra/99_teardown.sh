#!/usr/bin/env bash
# =====================================================================
# infra/99  Tear down, then show anything that could still bill.
#   bash infra/99_teardown.sh              # delete the GKE cluster (keeps data)
#   bash infra/99_teardown.sh --everything # also the image repo and the bucket
#                                          # (after grading! asks to confirm)
# =====================================================================
set -uo pipefail
source "$(dirname "$0")/env.sh"
gcloud config set project "$PROJECT_ID" >/dev/null

if gcloud container clusters describe "$CLUSTER" --zone "$ZONE" >/dev/null 2>&1; then
  echo "Deleting cluster $CLUSTER (takes a few minutes)..."
  gcloud container clusters delete "$CLUSTER" --zone "$ZONE" --quiet
else
  echo "No cluster $CLUSTER in $ZONE."
fi

if [[ "${1:-}" == "--everything" ]]; then
  read -r -p "Delete gs://$BUCKET (ALL landed data) and the image repo? Type the bucket name: " ans
  if [[ "$ans" == "$BUCKET" ]]; then
    gcloud artifacts repositories delete "$AR_REPO" --location "$REGION" --quiet || true
    gcloud storage rm --recursive "gs://$BUCKET" || true
  else
    echo "Not deleted."
  fi
fi

echo
echo "== Still present (anything listed here may bill) =="
echo "-- GKE clusters";   gcloud container clusters list --format="table(name,location,status)" 2>/dev/null
echo "-- VMs";            gcloud compute instances list --format="table(name,zone,status)" 2>/dev/null
echo "-- Disks (orphaned disks bill even with no VM)"
gcloud compute disks list --format="table(name,zone,sizeGb,users.len():label=ATTACHED)" 2>/dev/null
echo "-- Static IPs";     gcloud compute addresses list --format="table(name,region,status)" 2>/dev/null
echo "-- Load balancers"; gcloud compute forwarding-rules list --format="table(name,region)" 2>/dev/null
echo "-- Buckets (storage bills per GB-month)"
gcloud storage du --summarize --readable-sizes "gs://$BUCKET" 2>/dev/null || echo "   gs://$BUCKET gone"
