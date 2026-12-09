#!/usr/bin/env bash
# =====================================================================
# infra/01  One-time GCP setup: storage bucket + budget alert.
# Run this yourself from a terminal or Cloud Shell, logged in with
# `gcloud auth login`. No keys or tokens are written anywhere.
#
#   export PROJECT_ID=<your-project-id>
#   export BUCKET=<globally-unique-name>        # e.g. drr-<initials>-2026
#   export BILLING_ACCOUNT=<XXXXXX-XXXXXX-XXXXXX> # gcloud billing accounts list
#   bash infra/01_gcp_setup.sh
#
# Creates:
#   gs://$BUCKET  in us-central1. Costs only while data sits in it
#                 (about $0.02 per GB-month); delete it in infra/99.
#   a $50 budget that emails you at 25/50/90/100% of GROSS spend.
#   (Without --credit-types-treatment=exclude-all-credits, trial credits
#   net the cost to $0 and the alert never fires.)
#   IAM roles for the Compute Engine default service account, which
#   Cloud Build and the GKE nodes run as (infra/01b, explained there).
# Not safe to rerun as a whole (the bucket and budget already exist);
# rerun infra/01b on its own if needed.
# A budget alerts you; it does not stop spending. Tear down GKE right
# after each run.
# =====================================================================
set -euo pipefail
: "${PROJECT_ID:?set PROJECT_ID}" "${BUCKET:?set BUCKET}" "${BILLING_ACCOUNT:?set BILLING_ACCOUNT}"
REGION=us-central1

gcloud config set project "$PROJECT_ID"

# Only the APIs needed tonight. GKE / Artifact Registry come in infra/02.
gcloud services enable storage.googleapis.com billingbudgets.googleapis.com

# Bucket: one region (same as GKE later, so reads are free), no public access.
gcloud storage buckets create "gs://$BUCKET" \
  --location="$REGION" \
  --uniform-bucket-level-access \
  --public-access-prevention

# Budget alert on gross cost for this project only.
gcloud billing budgets create \
  --billing-account="$BILLING_ACCOUNT" \
  --display-name="drr-final-project" \
  --budget-amount=50USD \
  --filter-projects="projects/$PROJECT_ID" \
  --credit-types-treatment=exclude-all-credits \
  --threshold-rule=percent=0.25 \
  --threshold-rule=percent=0.50 \
  --threshold-rule=percent=0.90 \
  --threshold-rule=percent=1.00

# Roles for the service account Cloud Build and the GKE nodes run as.
bash "$(dirname "$0")/01b_service_accounts.sh"

echo
echo "Done. CPU quota available for GKE (enabling Compute is free):"
bash "$(dirname "$0")/00_quota_check.sh"
