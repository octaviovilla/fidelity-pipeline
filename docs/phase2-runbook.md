# Phase 2 runbook: import existing resources into CloudFormation

> Region `us-east-1`. Run every command from `~/DataEng/fidelity-pipeline/infra` on branch `phase-1-cdk`. Every imported resource has `DeletionPolicy: Retain`, so deleting a stack never deletes the resource.

## 2a. Verify the prep (no AWS changes)

```bash
npm run build && npx jest                                  # expect 30 passed
npx cdk synth --all --quiet
grep -l 'AWS::CDK::Metadata' cdk.out/*.template.json || echo "no metadata: OK"

# Every resource in each template must be in its mapping file
for s in Data Ingest; do
  echo "== $s"; jq -r '.Resources | to_entries[] | "\(.key) \(.value.Type) \(.value.DeletionPolicy)"' cdk.out/Fidelity${s}Stack.template.json
done
cat import/data-mapping.json import/ingest-mapping.json

# Stacks must not exist yet; bootstrap version must be >= 21
for s in FidelityNetworkStack FidelityDataStack FidelityIngestStack; do
  aws cloudformation describe-stacks --stack-name $s >/dev/null 2>&1 && echo "$s EXISTS" || echo "$s not found: OK"
done
aws ssm get-parameter --name /cdk-bootstrap/hnb659fds/version --query Parameter.Value --output text
```

The logical IDs listed for Data and Ingest must be exactly the keys in the two mapping files, each with `Retain`.

## 2b. Back up the tables

```bash
for t in FidelityHoldings MarketTicks; do
  aws dynamodb create-backup --table-name $t --backup-name ${t}-pre-cdk-import-20261116 \
    --query BackupDetails.[BackupName,BackupStatus] --output text
done
aws dynamodb list-backups --query "BackupSummaries[?contains(BackupName,'pre-cdk-import')].[BackupName,BackupStatus]" --output table
```
Wait until both show `AVAILABLE`.

## 2c. Deploy the network stack (normal deploy)

```bash
npx cdk deploy FidelityNetworkStack --require-approval never
```
Creates only the `WaitConditionHandle` placeholder.

## 2d. Import the tables

```bash
npx cdk import FidelityDataStack --resource-mapping import/data-mapping.json
aws cloudformation describe-stacks --stack-name FidelityDataStack --query Stacks[0].StackStatus --output text   # IMPORT_COMPLETE
```

## 2e. Import the Lambda, log group and schedule

```bash
npx cdk import FidelityIngestStack --resource-mapping import/ingest-mapping.json
aws cloudformation describe-stacks --stack-name FidelityIngestStack --query Stacks[0].StackStatus --output text  # IMPORT_COMPLETE
```

## 2f. Check

```bash
npx cdk diff FidelityDataStack FidelityIngestStack
```
Expected: no changes to the tables, log group or schedule. **The Lambda will show a `Code` change** (the CDK-built asset vs the live zip). That's expected; it's applied on the first `cdk deploy`, not by the import.

```bash
for s in FidelityDataStack FidelityIngestStack; do
  id=$(aws cloudformation detect-stack-drift --stack-name $s --query StackDriftDetectionId --output text)
  sleep 20
  aws cloudformation describe-stack-drift-detection-status --stack-drift-detection-id $id --query [StackDriftStatus,DetectionStatus] --output text
  aws cloudformation describe-stack-resource-drifts --stack-name $s \
    --query "StackResourceDrifts[].[LogicalResourceId,StackResourceDriftStatus]" --output table
done
```
Expected: `IN_SYNC` for both stacks.

After the next `:00` run:
```bash
aws logs tail /aws/lambda/PullFidelityPortfolio --since 15m
```
Expect a successful invocation and a new `FidelityHoldings` snapshot.

## Rollback

| Situation | Action |
|---|---|
| Import fails part-way | CloudFormation rolls back the import; resources are untouched. Fix and retry |
| Want to undo an import | `aws cloudformation delete-stack --stack-name <stack>`. Every resource is `Retain`, so it stays exactly as it is and is simply no longer managed |
| Table data damaged (shouldn't happen) | `aws dynamodb restore-table-from-backup --target-table-name <Name>-restored --backup-arn <arn>` from the 2b backups, then switch over |
| Network stack | `aws cloudformation delete-stack --stack-name FidelityNetworkStack` (only the placeholder) |
