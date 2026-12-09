#!/usr/bin/env bash
# =====================================================================
# infra/03  Create the GKE cluster for the Spark runs. TEAR DOWN with
# infra/99_teardown.sh as soon as the run is done - nodes bill per second.
#   export PROJECT_ID=... BUCKET=...
#   bash infra/03_gke_up.sh
#
# What it creates (sizes from infra/00_quota_check.sh):
#   zonal Standard cluster "drr" in us-central1-a (cluster fee covered by
#   the GKE free tier for one zonal cluster)
#   5 x e2-standard-4 nodes = 20 vCPU / 80 GB, pd-standard 100 GB boot disks
#   ~ $0.70/hour while it exists
#   namespace "drr", service account "spark" that may create pods there
# Nodes reach GCS and Artifact Registry as the Compute Engine default
# service account: no keys anywhere. The scopes below allow those calls,
# but the account also needs IAM roles, which infra/01b grants. Run it first.
# =====================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"

gcloud config set project "$PROJECT_ID" >/dev/null
gcloud services enable container.googleapis.com

if ! gcloud container clusters describe "$CLUSTER" --zone "$ZONE" >/dev/null 2>&1; then
  gcloud container clusters create "$CLUSTER" \
    --zone "$ZONE" \
    --num-nodes "$NODES" \
    --machine-type "$MACHINE" \
    --disk-type "$DISK_TYPE" \
    --disk-size "$DISK_GB" \
    --scopes "storage-rw,logging-write,monitoring" \
    --labels project=drr
fi

gcloud container clusters get-credentials "$CLUSTER" --zone "$ZONE"
kubectl apply -f "$(dirname "$0")/k8s/spark-rbac.yaml"
kubectl get nodes -o wide
echo
echo "Allocatable per node (Spark sizing in infra/05 assumes ~3.5 CPU / ~12 GB free):"
kubectl get nodes -o custom-columns=NAME:.metadata.name,CPU:.status.allocatable.cpu,MEM:.status.allocatable.memory
echo
echo "Cluster is up and BILLING. Tear down with: bash infra/99_teardown.sh"
