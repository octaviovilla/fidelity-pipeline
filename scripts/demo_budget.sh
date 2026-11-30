#!/usr/bin/env bash
# One-time: an AWS Budgets alert that emails you if MSK + EKS spend passes $5
# in a month. A single demo sitting costs ~$3-4, so this fires if the clusters
# are left running (~$21/day). Budgets data lags by several hours, so it's a
# backstop for a forgotten teardown, not a live meter.
#
# Filtered to MSK and EKS only, so the rest of the account's normal spend
# (Fargate stream, Lambdas, secrets) doesn't trigger it.
set -euo pipefail

EMAIL=${EMAIL:-vi.octavio11@gmail.com}   # same address as the pipeline's alarm emails
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

aws budgets create-budget --account-id "$ACCOUNT_ID" \
  --budget '{
    "BudgetName": "fidelity-kafka-eks-demo",
    "BudgetLimit": {"Amount": "5", "Unit": "USD"},
    "TimeUnit": "MONTHLY",
    "BudgetType": "COST",
    "CostFilters": {"Service": [
      "Amazon Managed Streaming for Apache Kafka",
      "Amazon Elastic Kubernetes Service",
      "Amazon Elastic Container Service for Kubernetes"
    ]}
  }' \
  --notifications-with-subscribers "[{
    \"Notification\": {\"NotificationType\": \"ACTUAL\", \"ComparisonOperator\": \"GREATER_THAN\",
                       \"Threshold\": 100, \"ThresholdType\": \"PERCENTAGE\"},
    \"Subscribers\": [{\"SubscriptionType\": \"EMAIL\", \"Address\": \"$EMAIL\"}]
  }]"

echo "Budget fidelity-kafka-eks-demo created; alerts go to $EMAIL."
echo "Check it: aws budgets describe-budget --account-id $ACCOUNT_ID --budget-name fidelity-kafka-eks-demo"
