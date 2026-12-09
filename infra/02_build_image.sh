#!/usr/bin/env bash
# =====================================================================
# infra/02  Build the Spark image with Cloud Build -> Artifact Registry.
# Run from the repo root (Cloud Shell recommended). Rerun after code changes.
#   export PROJECT_ID=... BUCKET=...
#   bash infra/02_build_image.sh
# Creates (first run only): Artifact Registry repo "drr" in us-central1.
# Cost: Cloud Build free tier covers this; image storage is ~1 GB
# (Artifact Registry gives 0.5 GB free, then ~$0.10/GB-month).
# =====================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$(dirname "$0")/.."

gcloud config set project "$PROJECT_ID" >/dev/null
gcloud services enable artifactregistry.googleapis.com cloudbuild.googleapis.com

if ! gcloud artifacts repositories describe "$AR_REPO" --location="$REGION" >/dev/null 2>&1; then
  gcloud artifacts repositories create "$AR_REPO" --repository-format=docker \
    --location="$REGION" --description="Dependency Risk Radar Spark image"
fi

echo "Uploading only these files (see .gcloudignore):"
gcloud meta list-files-for-upload | sort
gcloud builds submit --config infra/spark-image/cloudbuild.yaml \
  --substitutions "_IMAGE=$IMAGE" .
echo "Built $IMAGE"
