#!/usr/bin/env bash
# =====================================================================
# infra/01b  Give the Compute Engine default service account the roles
# that Cloud Build (infra/02) and the GKE nodes (infra/03-05) need.
# Safe to rerun. infra/01 calls it; run it yourself if 01 already ran.
#   export PROJECT_ID=... BUCKET=...
#   bash infra/01b_service_accounts.sh
#
# Why: since mid-2024, new projects run Cloud Build as the Compute Engine
# default service account (PROJECT_NUMBER-compute@developer.gserviceaccount.com)
# and give it no roles. The GKE nodes from infra/03 run as the same account.
# Without these roles, the build fails with
#   "...-compute@... does not have storage.objects.get access"
# and later the nodes can't pull the image or read and write the bucket.
# The node OAuth scopes in infra/03 (storage-rw, ...) allow these calls but
# don't grant them. The account also needs the IAM roles below.
#
# Grants (permissions only, no cost):
#   project: roles/cloudbuild.builds.builder  (read build source, write logs, push image)
#            roles/artifactregistry.reader    (nodes pull the Spark image)
#            roles/logging.logWriter, roles/monitoring.metricWriter (node logs/metrics)
#   bucket:  roles/storage.objectAdmin on gs://$BUCKET only, not every bucket
# =====================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"

gcloud config set project "$PROJECT_ID" >/dev/null
# The default compute account is created when the Compute Engine API is enabled.
gcloud services enable compute.googleapis.com

PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
SA="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"

for _ in $(seq 1 30); do
  gcloud iam service-accounts describe "$SA" >/dev/null 2>&1 && break
  echo "Waiting for $SA to exist..."; sleep 5
done

for ROLE in roles/cloudbuild.builds.builder roles/artifactregistry.reader \
            roles/logging.logWriter roles/monitoring.metricWriter; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="serviceAccount:$SA" --role="$ROLE" --condition=None --format=none
  echo "project  $ROLE -> $SA"
done

gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
  --member="serviceAccount:$SA" --role="roles/storage.objectAdmin" --format=none
echo "bucket   roles/storage.objectAdmin on gs://$BUCKET -> $SA"

echo
echo "Done. IAM changes can take a minute or two to apply before infra/02 works."
