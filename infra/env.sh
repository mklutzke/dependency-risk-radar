# Shared settings for infra/*.sh. Sourced, not run.
# Set PROJECT_ID and BUCKET in your shell first; everything else has a default.
: "${PROJECT_ID:?export PROJECT_ID=<your-project-id>}"
: "${BUCKET:?export BUCKET=<your-bucket-name>}"
REGION=${REGION:-us-central1}
ZONE=${ZONE:-us-central1-a}
CLUSTER=${CLUSTER:-drr}
NAMESPACE=${NAMESPACE:-drr}
AR_REPO=${AR_REPO:-drr}
IMAGE=${IMAGE:-$REGION-docker.pkg.dev/$PROJECT_ID/$AR_REPO/spark:latest}

# Cluster size, from infra/00_quota_check.sh (CPUS_ALL_REGIONS = 24, SSD_TOTAL_GB = 400):
# 5 x e2-standard-4 = 20 vCPU, leaving 4 for GKE's surge node. pd-standard boot
# disks so they don't count against the 400 GB SSD quota.
NODES=${NODES:-5}
MACHINE=${MACHINE:-e2-standard-4}
DISK_TYPE=${DISK_TYPE:-pd-standard}
DISK_GB=${DISK_GB:-100}

# Wait until the Job's pod exists and is running (or explain why it isn't).
wait_for_pod() {
  local run=$1
  for _ in $(seq 1 60); do
    kubectl -n "$NAMESPACE" get pod -l "drr/run=$run" -o name 2>/dev/null | grep -q . && break
    sleep 2
  done
  if ! kubectl -n "$NAMESPACE" wait --for=condition=ready pod -l "drr/run=$run" --timeout=300s; then
    echo "Pod not running after 5 min. Status:"
    kubectl -n "$NAMESPACE" get pods -l "drr/run=$run"
    kubectl -n "$NAMESPACE" describe pod -l "drr/run=$run" | tail -25
    return 1
  fi
}
