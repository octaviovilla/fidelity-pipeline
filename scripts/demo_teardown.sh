#!/usr/bin/env bash
# Tear down the Kafka + EKS demo (PLAN_KAFKA_EKS.md Phase 6) and confirm both
# clusters are gone. Together they bill ~$0.88/hour until this finishes.
#
# Usage, from the repo root:
#   scripts/demo_teardown.sh
#
# Order matters: FidelityEksStack uses FidelityKafkaStack's security group and
# exports, so EKS is deleted first. Deleting the EKS cluster also removes every
# pod, Job and Kubernetes object on it.
#
# Afterwards, remove both stacks from infra/lib/stage.ts and merge. Until then,
# the next CodePipeline run (any merge to main) would create them again.
set -euo pipefail

REGION=us-east-1
cd "$(dirname "$0")/.."

# ---------------------------------------------------------------- preflight
# FidelityStreamStack (the always-on market stream) uses FidelityKafkaStack's
# client security group and producer policy while Phase 2 is on. If any stack
# other than FidelityEksStack still imports a Kafka export, deleting Kafka
# fails partway, after EKS is already gone. Turn Phase 2 off first: empty
# "mskBootstrapServers" in infra/cdk.json, merge, let the pipeline deploy.
echo "==> Checking nothing outside the demo still uses FidelityKafkaStack"
blocked=0
if aws cloudformation describe-stacks --region "$REGION" --stack-name FidelityKafkaStack >/dev/null 2>&1; then
  for export_name in $(aws cloudformation list-exports --region "$REGION" \
      --query "Exports[?ExportingStackId!=null && contains(ExportingStackId, 'stack/FidelityKafkaStack/')].Name" \
      --output text); do
    importers=$(aws cloudformation list-imports --region "$REGION" --export-name "$export_name" \
      --query "Imports" --output text 2>/dev/null || true)
    for s in $importers; do
      if [[ "$s" != "FidelityEksStack" ]]; then
        echo "!! $s still imports $export_name" >&2
        blocked=1
      fi
    done
  done
fi
if [[ $blocked -ne 0 ]]; then
  echo "Stopped before deleting anything. Turn Phase 2 off first (empty mskBootstrapServers in infra/cdk.json, merge, wait for the pipeline), then rerun." >&2
  exit 1
fi

# ---------------------------------------------------------------- evidence
if ! ls docs/evidence/lag-*.log >/dev/null 2>&1; then
  echo "No lag-check log saved in docs/evidence/. Once the clusters are gone it can't be recovered."
  if kubectl -n fidelity get job lag-check >/dev/null 2>&1; then
    mkdir -p docs/evidence
    kubectl -n fidelity logs job/lag-check > "docs/evidence/lag-$(date +%F).log"
    kubectl -n fidelity describe hpa ticks-consumer > "docs/evidence/hpa-$(date +%F).txt" || true
    echo "Saved it to docs/evidence/ just now."
  else
    read -r -p "Tear down anyway? [y/N] " ok
    [[ "$ok" == "y" || "$ok" == "Y" ]] || { echo "Stopped. Nothing deleted."; exit 1; }
  fi
fi

# ---------------------------------------------------------------- delete
delete_stack() {
  local stack=$1
  if ! aws cloudformation describe-stacks --region "$REGION" --stack-name "$stack" >/dev/null 2>&1; then
    echo "==> $stack: already gone"
    return
  fi
  echo "==> Deleting $stack (EKS takes ~10-15 min, Kafka a few min)"
  aws cloudformation delete-stack --region "$REGION" --stack-name "$stack"
  if ! aws cloudformation wait stack-delete-complete --region "$REGION" --stack-name "$stack"; then
    echo "!! $stack did not delete cleanly. Most recent failures:" >&2
    aws cloudformation describe-stack-events --region "$REGION" --stack-name "$stack" \
      --query "StackEvents[?contains(ResourceStatus,'FAILED')].[LogicalResourceId,ResourceStatusReason]" \
      --max-items 10 --output table >&2
    echo "Fix the cause and rerun this script. The cluster may still be billing." >&2
    exit 1
  fi
  echo "    $stack deleted"
}

delete_stack FidelityEksStack
delete_stack FidelityKafkaStack

# ---------------------------------------------------------------- confirm
echo "==> Checking nothing is left billing"
left=0
if aws eks list-clusters --region "$REGION" --query "clusters" --output text | grep -qw fidelity-eks; then
  echo "!! EKS cluster fidelity-eks still exists" >&2; left=1
fi
if [[ -n "$(aws kafka list-clusters-v2 --region "$REGION" --cluster-name-filter fidelity-ticks \
      --query 'ClusterInfoList[].ClusterName' --output text)" ]]; then
  echo "!! MSK cluster fidelity-ticks still exists" >&2; left=1
fi
if aws ecr describe-repositories --region "$REGION" --repository-names fidelity/ticks-consumer >/dev/null 2>&1; then
  echo "!! ECR repository fidelity/ticks-consumer still exists (small storage cost only)" >&2
fi
[[ $left -eq 0 ]] || exit 1

echo "==> Both clusters are gone. Billing has stopped."
echo
echo "Last step, so the pipeline doesn't recreate them on its next run:"
echo "  remove FidelityKafkaStack and FidelityEksStack from infra/lib/stage.ts, then"
echo "  git checkout -b remove-kafka-eks && git commit -am 'Remove Kafka/EKS demo stacks from the pipeline' && git push -u origin remove-kafka-eks"
echo "  and merge that PR."
