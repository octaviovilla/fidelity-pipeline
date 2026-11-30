#!/usr/bin/env bash
# Demo-day deploy for the Kafka + EKS extension (PLAN_KAFKA_EKS.md).
#
# Run AFTER FidelityKafkaStack and FidelityEksStack have been deployed by
# CodePipeline. It reads their outputs, builds and pushes both images, fills in
# the k8s settings, and applies everything in order.
#
# Usage, from the repo root:
#   scripts/demo_deploy.sh            # build, push, apply consumer, create topic
#   scripts/demo_deploy.sh replay     # also start the lag check and replay, and watch the HPA
#   scripts/demo_deploy.sh lag        # also start a lag check only (no replay)
#
# Needs: aws CLI (as exerciseuser), docker with buildx, kubectl.
set -euo pipefail

REGION=us-east-1
TAG=${TAG:-v1}
cd "$(dirname "$0")/.."

out() {  # out <stack> <output key>
  aws cloudformation describe-stacks --region "$REGION" --stack-name "$1" \
    --query "Stacks[0].Outputs[?OutputKey=='$2'].OutputValue" --output text
}

echo "==> Reading stack outputs"
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
CLUSTER_ARN=$(out FidelityKafkaStack ClusterArn)
CONSUMER_REPO=$(out FidelityEksStack ConsumerRepoUri)
REPLAY_REPO=$(out FidelityEksStack ReplayRepoUri)
EKS_CLUSTER=$(out FidelityEksStack ClusterName)
BOOTSTRAP=$(aws kafka get-bootstrap-brokers --region "$REGION" --cluster-arn "$CLUSTER_ARN" \
  --query BootstrapBrokerStringSaslIam --output text)
LAKE_BUCKET="fidelity-lake-${ACCOUNT_ID}-${REGION}"
STREAM_BUCKET="fidelity-ticks-stream-${ACCOUNT_ID}-${REGION}"

for v in CLUSTER_ARN CONSUMER_REPO REPLAY_REPO EKS_CLUSTER BOOTSTRAP; do
  if [[ -z "${!v}" || "${!v}" == "None" ]]; then
    echo "Missing $v -- are both stacks deployed?" >&2; exit 1
  fi
done
echo "    cluster: $EKS_CLUSTER   brokers: ${BOOTSTRAP%%,*},..."

echo "==> Building and pushing images ($TAG, arm64)"
aws ecr get-login-password --region "$REGION" | \
  docker login --username AWS --password-stdin "${ACCOUNT_ID}.dkr.ecr.${REGION}.amazonaws.com"
docker buildx build --platform linux/arm64 -t "$CONSUMER_REPO:$TAG" --push src/ticks_consumer
docker buildx build --platform linux/arm64 -f scripts/replay.Dockerfile -t "$REPLAY_REPO:$TAG" --push .

echo "==> Filling in k8s settings"
# Each kustomization is copied with real values filled in, swapped in only for
# the kubectl apply, then restored. The committed files keep their placeholders,
# so no account details end up in git.
for dir in k8s k8s/jobs/create-topic k8s/jobs/replay k8s/jobs/lag-check; do
  sed -e "s#ACCOUNT_ID.dkr.ecr.us-east-1.amazonaws.com/fidelity/ticks-consumer#${CONSUMER_REPO}#" \
      -e "s#ACCOUNT_ID.dkr.ecr.us-east-1.amazonaws.com/fidelity/ticks-replay#${REPLAY_REPO}#" \
      -e "s#newTag: v1#newTag: ${TAG}#" \
      -e "s#MSK_BOOTSTRAP_SERVERS=REPLACE_ME#MSK_BOOTSTRAP_SERVERS=${BOOTSTRAP}#" \
      -e "s#LAKE_BUCKET=fidelity-lake-ACCOUNT_ID-us-east-1#LAKE_BUCKET=${LAKE_BUCKET}#" \
      -e "s#STREAM_BUCKET=fidelity-ticks-stream-ACCOUNT_ID-us-east-1#STREAM_BUCKET=${STREAM_BUCKET}#" \
      "$dir/kustomization.yaml" > "$dir/kustomization.yaml.gen"
done

apply() {  # apply <kustomize dir>, using the generated kustomization
  local dir=$1
  cp "$dir/kustomization.yaml" "$dir/kustomization.yaml.orig"
  mv "$dir/kustomization.yaml.gen" "$dir/kustomization.yaml"
  kubectl apply -k "$dir" || { mv "$dir/kustomization.yaml.orig" "$dir/kustomization.yaml"; return 1; }
  mv "$dir/kustomization.yaml.orig" "$dir/kustomization.yaml"
}

echo "==> Pointing kubectl at $EKS_CLUSTER"
aws eks update-kubeconfig --region "$REGION" --name "$EKS_CLUSTER"

echo "==> Applying namespace, service accounts, consumer and HPA"
apply k8s
kubectl -n fidelity rollout status deployment/ticks-consumer --timeout=5m

echo "==> Creating the market-ticks topic"
kubectl -n fidelity delete job create-topic --ignore-not-found
apply k8s/jobs/create-topic
kubectl -n fidelity wait --for=condition=complete job/create-topic --timeout=5m
kubectl -n fidelity logs job/create-topic

start_lag_check() {
  kubectl -n fidelity delete job lag-check --ignore-not-found
  apply k8s/jobs/lag-check
  echo "    Lag:   kubectl -n fidelity logs -f job/lag-check"
}

if [[ "${1:-}" == "replay" ]]; then
  echo "==> Starting the lag check (every 30 s for 60 min)"
  start_lag_check
  echo "==> Starting the replay"
  kubectl -n fidelity delete job replay --ignore-not-found
  apply k8s/jobs/replay
  echo "    Logs:  kubectl -n fidelity logs -f job/replay"
  echo "==> Watching the HPA (Ctrl-C to stop)"
  kubectl -n fidelity get hpa ticks-consumer -w
elif [[ "${1:-}" == "lag" ]]; then
  echo "==> Starting the lag check"
  start_lag_check
else
  echo "==> Done. Start the replay (with a lag check) with: scripts/demo_deploy.sh replay"
fi

rm -f k8s/kustomization.yaml.gen k8s/jobs/*/kustomization.yaml.gen
