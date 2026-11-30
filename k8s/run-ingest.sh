#!/usr/bin/env bash
# Run the ingestion (src/ingest.py) as a Kubernetes Job in your Onyxia namespace.
# From the repository root, in a terminal of the Onyxia VS Code service:
#     bash k8s/run-ingest.sh
#
# Creates what the Job reads, none of it committed:
#   ConfigMap hf-ingest-script   the script itself, refreshed at each run
#   ConfigMap hf-s3-config       AWS_ENDPOINT_URL, AWS_DEFAULT_REGION, LAB_BUCKET_NAME
#   Secret    hf-s3-credentials  the temporary S3 credentials of the service, deleted at the end
set -euo pipefail
cd "$(dirname "$0")/.."

: "${KUBERNETES_NAMESPACE:?Run this script from an Onyxia service.}"
: "${AWS_ACCESS_KEY_ID:?Missing S3 credentials: restart the service.}"
endpoint="${S3_ENDPOINT_URL:-${AWS_ENDPOINT_URL:-https://${AWS_S3_ENDPOINT:?Missing S3 endpoint.}}}"

apply() { kubectl apply -f - >/dev/null; }

kubectl create configmap hf-ingest-script --from-file=ingest.py=src/ingest.py --dry-run=client -o yaml | apply
kubectl create configmap hf-s3-config \
  --from-literal=AWS_ENDPOINT_URL="$endpoint" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
  --from-literal=LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}" \
  --dry-run=client -o yaml | apply

# The credentials go through a temporary file readable only by you: never printed, never committed.
env_file=$(umask 077; mktemp)
trap 'rm -f "$env_file"' EXIT
printf 'AWS_ACCESS_KEY_ID=%s\nAWS_SECRET_ACCESS_KEY=%s\nAWS_SESSION_TOKEN=%s\n' \
  "$AWS_ACCESS_KEY_ID" "$AWS_SECRET_ACCESS_KEY" "${AWS_SESSION_TOKEN:-}" > "$env_file"
kubectl create secret generic hf-s3-credentials --from-env-file="$env_file" --dry-run=client -o yaml | apply
rm -f "$env_file"

# A finished Job cannot be started again: delete the previous one first.
kubectl delete job hf-ingest --ignore-not-found >/dev/null
kubectl apply -f k8s/ingest-job.yaml

echo "Waiting for the Job (10 min at most)..."
state=""
for _ in $(seq 120); do
  state=$(kubectl get job hf-ingest -o jsonpath='{.status.conditions[?(@.status=="True")].type}')
  case "$state" in *Complete* | *Failed*) break ;; esac
  sleep 5
done

kubectl logs job/hf-ingest || true
kubectl delete secret hf-s3-credentials >/dev/null # temporary credentials are not left in the cluster
echo "Job hf-ingest: ${state:-still running after 10 min}"
[[ "$state" == *Complete* ]]
