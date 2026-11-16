# AWS Audit: Fidelity Pipeline

> Read-only audit by Kiro, November 15, 2026. Secret values and the account ID are redacted.

## Update: November 15, 2026, 10:40 PM PT

Changes made after the audit below, all checked by Kiro afterwards:

| Item | State now |
|---|---|
| Secret `fidelity-pipeline/snaptrade` | Created. Fields: `SNAPTRADE_CLIENT_ID`, `SNAPTRADE_CONSUMER_KEY` |
| Secret `fidelity-pipeline/alpaca` | Created. Fields: `ALPACA_API_KEY_ID`, `ALPACA_API_SECRET_KEY`, `ALPACA_BASE_URL` (`https://paper-api.alpaca.markets`) |
| Lambda environment variables | Only `SNAPTRADE_SECRET_ID` |
| Lambda code | Reads the keys from Secrets Manager. Backup at `s3://fidelity-lambda-deploy-24309/backup/fidelity_lambda_pre_secrets_20261115.zip` |
| Test run | Succeeded at 2026-11-16 06:37 UTC (10:37 PM PT), about 5.9 s |
| `~/Documents/alpaca keys` | Deleted |
| `TradingPipelineRole` | **Not changed.** It's also attached through an instance profile to the running EC2 instance `i-01268aa996c1f8237`, which the first audit missed |

Issues 2 and 5 below are now fixed. Issue 3 is on hold until the EC2 instance is dealt with.

---

## AWS identity and region

| Field | Value |
|---|---|
| IAM user | `arn:aws:iam::[REDACTED]:user/exerciseuser` |
| Default region | `us-east-1` |

## Pipeline resources

| Type | Name | Notes |
|---|---|---|
| Lambda | `PullFidelityPortfolio` | python3.15, arm64, 128 MB, 30 s timeout, handler `lambda_function.lambda_handler`, no layers, X-Ray off. Last modified 2026-11-15 02:28 UTC |
| EventBridge Scheduler | `HourlyFidelitySnapshot` | `cron(0 * * * ? *)`, America/Los_Angeles, ENABLED, 0 retries, max event age 24 h. Created 2026-11-14 18:34 PT |
| DynamoDB | `FidelityHoldings` | PK `account_id`, SK `snapshot_time`, on-demand, 100 items |
| DynamoDB | `MarketTicks` | PK `symbol`, SK `timestamp`, on-demand, 6 items. No deployed code writes to it |
| S3 | `fidelity-lambda-deploy-24309` | `fidelity_lambda.zip` (16.4 MB) |
| CloudWatch Logs | `/aws/lambda/PullFidelityPortfolio` | Active. Recent runs take about 5.4 s and peak at 118 MB |
| IAM role | `TradingPipelineRole` | Lambda execution role |
| IAM role | `Amazon_EventBridge_Scheduler_LAMBDA_70c67dd07f` | Lets the scheduler invoke the Lambda |

**Not found for this pipeline:** Secrets Manager secrets, SSM parameters, SNS topics, a dead-letter queue, API Gateway, or a CloudFormation stack (it was deployed by hand).

**Unrelated resources in the account:** `mechef-*` and Amplify Lambdas, the Kinesis stream `edge-processed-data` and the S3 buckets `mac-edge-metrics-ovio*` (edge-kafka project), the `sm-de-tutorial` Step Function, and course/Amplify CloudFormation stacks.

## What the Lambda does

1. Lists the SnapTrade-linked accounts with `account_information.list_user_accounts` (deprecated).
2. Gets each account's positions with `account_information.get_all_account_positions(account_id)`.
3. Normalizes each position to `{symbol, description, kind, units, price, cost_basis}` and converts floats to `Decimal`.
4. Writes one item per account to `FidelityHoldings` with `account_id`, `snapshot_time` (ISO-8601 UTC), `account_name`, `account_number` and `positions[]`.
5. Returns 200 with the number of accounts saved.

**Alpaca:** none of the deployed code uses Alpaca. There are no Alpaca imports, endpoints or environment variables, and no orders are placed. The pipeline only reads data.

## Credentials (names and locations only)

| Credential | Location |
|---|---|
| `SNAPTRADE_CLIENT_ID` | Lambda environment variable (plain text) |
| `SNAPTRADE_CONSUMER_KEY` | Lambda environment variable (plain text) |
| Alpaca key and secret | `~/Documents/alpaca keys` (plain text, local only) |
| AWS access key | `~/.aws/credentials` [default] |

## IAM: `TradingPipelineRole`

- **Policies:** `AWSLambdaBasicExecutionRole`, `AmazonDynamoDBFullAccess`, `AmazonS3FullAccess`, `SecretsManagerReadWrite`
- **Trust policy:** `lambda.amazonaws.com`, `ec2.amazonaws.com`

## Dependencies

- `snaptrade-python-sdk` 13.2.1
- `aiohttp` (bundled)
- `boto3` (included in the Lambda runtime)

## Issues found

1. `list_user_accounts` is deprecated and logs a warning on every run.
2. The SnapTrade keys are plain environment variables, not Secrets Manager secrets.
3. The IAM role has much more access than it needs. The Lambda only needs `dynamodb:PutItem` on `FidelityHoldings` plus logs, and EC2 doesn't need to be in the trust policy.
4. With 0 retries, no dead-letter queue and no alerts, failed snapshots are dropped silently.
5. The Alpaca keys are stored in plain text on disk.
6. There's no infrastructure-as-code, so the pipeline can't be rebuilt from code.
7. `MarketTicks` has data, but none of the deployed code writes to it. It was probably written by a local script.
8. The Alpaca phase hasn't been built yet.

---

## Addendum: EC2 audit, November 15, 2026, 11:00 PM PT

> Read-only checks by Kiro from AWS records. The server has no Systems Manager agent, so its files and processes couldn't be inspected.

**Correction to issue 7:** `MarketTicks` is written by the EC2 server `AlpacaMarketStream`, not by a local script.

### Instance

| Field | Value |
|---|---|
| ID / name | `i-01268aa996c1f8237` / `AlpacaMarketStream` |
| Type / AMI | `t3.micro` / Amazon Linux 2023 `ami-096ef200a877f36af` |
| Launched | 2026-11-14 20:48 UTC |
| Network | `vpc-15105c71` (default), `subnet-0c55e57a`, `us-east-1d`, public IP (not Elastic) |
| Key pair / profile | `TradingPipeline` / `TradingPipelineRole` |
| Disk | `vol-0152d1d69da2cf40a`, 8 GB gp3, unencrypted, DeleteOnTermination=true |

### MarketTicks

6 rows, all `BTC/USD`, written 2026-11-15 00:22–00:29 UTC. Shape: `{symbol, timestamp, price, size}`. No TTL, no deletion protection.

### SSH exposure

- Nothing in the account depends on inbound SSH: no other security groups, VPC Lambdas, ECS, load balancers, CodeDeploy or Instance Connect endpoints reference the server.
- CloudTrail: `exerciseuser` created `launch-wizard-1` on 2026-11-14, first allowing one home IPv6 /32, then added `0.0.0.0/0` at 22:58 UTC. All Instance Connect sessions came from `exerciseuser` at one home IP, without MFA.
- **Fixed 2026-11-15:** `0.0.0.0/0` rule (`sgr-019ec530cd0b5ac1c`) removed. Only rule now: TCP 22 from `18.206.107.24/29` (`sgr-0809e835a7a86eaac`, EC2 Instance Connect us-east-1). Instance Connect test succeeded.
- **Added 2026-11-15:** VPC flow log `fl-0effc84b997d0a75e` (ALL traffic) → `/vpc/flowlogs/vpc-15105c71`, 30-day retention, role `FidelityVpcFlowLogsRole`. Status ACTIVE / SUCCESS.

### Role usage (service last-accessed)

Services used under `TradingPipelineRole`: Secrets Manager, KMS, DynamoDB, CloudWatch Logs (all last used 2026-11-16 06:37 UTC) and S3 (2026-11-15 02:13 UTC). The 06:37 times match the Lambda test run, which shares the role, so they don't prove the stream is still running.

### New issues

9. The stream code exists only on the server, and its disk is deleted if the instance is terminated.
10. The disk is unencrypted.
11. No Systems Manager agent, so there's no logged, key-free access.
12. No MFA on `exerciseuser`.
13. No alarm if the stream stops; `MarketTicks` has no deletion protection.
