# Fidelity Portfolio Pipeline (SnapTrade → AWS)

> **Status:** Phase 1 is live. It takes an hourly, read-only snapshot of Fidelity holdings. Phase 2 (Alpaca trading) is **not built yet**.
> **Built:** November 14, 2026 · **Last updated:** November 15, 2026 (keys moved to Secrets Manager) · **Region:** `us-east-1` · **Deployed by hand** in the AWS console and CLI (no infrastructure-as-code)

## Overview

Once an hour, an AWS Lambda function uses **SnapTrade** to read the positions in a linked **Fidelity** account. It saves a snapshot of those positions to **DynamoDB**, building up a history of the portfolio over time.

This pipeline does not place any orders. **Fidelity doesn't allow programmatic trading**, so SnapTrade can only read the Fidelity account. Any automated trading has to happen in a **separate Alpaca account** (paper trading for now). There is no Alpaca code in AWS yet.

## Architecture

```
┌─────────────────────────────┐
│ EventBridge Scheduler       │  HourlyFidelitySnapshot
│ cron(0 * * * ? *)  PT       │  (top of every hour)
└──────────────┬──────────────┘
               ▼
┌─────────────────────────────┐      ┌──────────────┐      ┌──────────────┐
│ Lambda: PullFidelityPortfolio│────▶│  SnapTrade   │────▶│   Fidelity   │
│ python3.15 · arm64 · 128 MB │◀────│     API      │◀────│ (read-only)  │
└──────────────┬──────────────┘      └──────────────┘      └──────────────┘
               ▼
┌─────────────────────────────┐      ┌─────────────────────────────┐
│ DynamoDB: FidelityHoldings  │      │ CloudWatch Logs             │
│ PK account_id · SK snapshot │      │ /aws/lambda/PullFidelity... │
└─────────────────────────────┘      └─────────────────────────────┘

        ┄┄┄┄ Planned (not deployed) ┄┄┄┄
        FidelityHoldings ──▶ Decision logic ──▶ Alpaca API (separate account, orders)
        (Fidelity itself stays read-only; trades never go to Fidelity)
```

## Components

| Component | Name | Purpose |
|---|---|---|
| Schedule | `HourlyFidelitySnapshot` (EventBridge Scheduler) | Runs the Lambda at the top of every hour, Pacific time |
| Compute | `PullFidelityPortfolio` (Lambda) | Fetches positions and writes a snapshot |
| Data source | SnapTrade → Fidelity | Brokerage aggregation (read-only OAuth link) |
| Storage | `FidelityHoldings` (DynamoDB, on-demand) | Hourly snapshots of holdings |
| Storage (unused) | `MarketTicks` (DynamoDB, on-demand) | PK `symbol`, SK `timestamp`. Has a few items but **no deployed code writes to it** |
| Artifacts | S3 `fidelity-lambda-deploy-24309` | `fidelity_lambda.zip` deployment package (~16 MB) |
| Backup | S3 `backup/fidelity_lambda_pre_secrets_20261115.zip` | Lambda code from before the Secrets Manager change |
| Secrets | `fidelity-pipeline/snaptrade` (Secrets Manager) | SnapTrade client ID and consumer key, read by the Lambda |
| Secrets | `fidelity-pipeline/alpaca` (Secrets Manager) | Alpaca key ID, secret and base URL (paper). Not used by any code yet |
| Logs | `/aws/lambda/PullFidelityPortfolio` | Invocation logs |
| IAM | `TradingPipelineRole` | Lambda execution role. **Also attached to the running EC2 instance `i-01268aa996c1f8237`** through an instance profile |
| Scheduler IAM | `Amazon_EventBridge_Scheduler_LAMBDA_70c67dd07f` | Lets the scheduler invoke the Lambda |
| Trading | Alpaca | **Not wired in yet** |

## Data flow

1. **Trigger:** EventBridge Scheduler fires `cron(0 * * * ? *)` in `America/Los_Angeles`. There are no retries on failure (`MaximumRetryAttempts: 0`), and the maximum event age is 24 hours.
2. **Load keys and list accounts:** On a cold start, the function reads the SnapTrade keys from the secret named in `SNAPTRADE_SECRET_ID` and caches them. It then calls `account_information.list_user_accounts` to get every brokerage account linked in SnapTrade.
3. **Fetch positions:** For each account, it calls `account_information.get_all_account_positions(account_id)`.
4. **Normalize:** Each position becomes `{symbol, description, kind, units, price, cost_basis}`. Floats are converted to `Decimal` so DynamoDB accepts them.
5. **Persist:** It writes one item per account to `FidelityHoldings`.
6. **Return:** HTTP 200 with the number of accounts saved.

### `FidelityHoldings` item shape

| Attribute | Type | Notes |
|---|---|---|
| `account_id` | String (PK) | SnapTrade account ID |
| `snapshot_time` | String (SK) | ISO-8601 UTC |
| `account_name` | String | |
| `account_number` | String | Sensitive data |
| `positions` | List of Maps | symbol, description, kind, units, price, cost_basis |

## Lambda configuration

| Setting | Value |
|---|---|
| Handler | `lambda_function.lambda_handler` |
| Runtime / arch | python3.15 / arm64 |
| Memory / timeout | 128 MB / 30 s (a typical run takes about 5.4 s and peaks around 118 MB) |
| Ephemeral storage | 512 MB |
| Layers | None (all dependencies bundled in the zip) |
| Tracing | X-Ray off |

### Dependencies

| Package | Version | Notes |
|---|---|---|
| `snaptrade-python-sdk` | 13.2.1 | SnapTrade client |
| `aiohttp` | bundled | Dependency of the SDK |
| `boto3` | Lambda runtime | DynamoDB writes |

## Configuration and credentials

| Name | Where it lives | Notes |
|---|---|---|
| `SNAPTRADE_SECRET_ID` | Lambda environment variable | The only environment variable. Value: `fidelity-pipeline/snaptrade` |
| `SNAPTRADE_CLIENT_ID`, `SNAPTRADE_CONSUMER_KEY` | Secrets Manager `fidelity-pipeline/snaptrade` | Moved from plain environment variables on 2026-11-15 |
| `ALPACA_API_KEY_ID`, `ALPACA_API_SECRET_KEY`, `ALPACA_BASE_URL` | Secrets Manager `fidelity-pipeline/alpaca` | Paper trading (`https://paper-api.alpaca.markets`). The local file `~/Documents/alpaca keys` was deleted |
| AWS CLI credentials | `~/.aws/credentials` (IAM user `exerciseuser`) | Switch to SSO or short-lived credentials |

> ⚠️ Never commit secret values to this repo.
>
> ⚠️ The SnapTrade and Alpaca keys were stored in plain text before 2026-11-15. **Make new keys in both dashboards, turn off the old ones,** then update the secrets with `aws secretsmanager put-secret-value`.

## Deploying an update

```bash
# 1. Build the package (code + dependencies)
mkdir -p build && pip install snaptrade-python-sdk==13.2.1 -t build/ \
  --platform manylinux2014_aarch64 --only-binary=:all:
cp lambda_function.py build/
(cd build && zip -r ../fidelity_lambda.zip .)

# 2. Upload and update the function
aws s3 cp fidelity_lambda.zip s3://fidelity-lambda-deploy-24309/fidelity_lambda.zip
aws lambda update-function-code --function-name PullFidelityPortfolio \
  --s3-bucket fidelity-lambda-deploy-24309 --s3-key fidelity_lambda.zip
```

> `lambda_function.py` in this folder is the current deployed source (no keys in it). It isn't in git yet.

## Running and checking manually

```bash
# Run once now
aws lambda invoke --function-name PullFidelityPortfolio out.json && cat out.json

# Follow the logs
aws logs tail /aws/lambda/PullFidelityPortfolio --follow

# Pause or resume the hourly schedule
aws scheduler get-schedule --name HourlyFidelitySnapshot
# (use update-schedule with --state DISABLED / ENABLED)

# Count stored snapshots
aws dynamodb scan --table-name FidelityHoldings --select COUNT
```

## Rolling back the Secrets Manager change

```bash
# 1. Restore the old code
aws lambda update-function-code --function-name PullFidelityPortfolio \
  --s3-bucket fidelity-lambda-deploy-24309 \
  --s3-key backup/fidelity_lambda_pre_secrets_20261115.zip

# 2. Restore the old environment variables (values come from the snaptrade secret)
aws lambda update-function-configuration --function-name PullFidelityPortfolio \
  --environment "Variables={SNAPTRADE_CLIENT_ID=<value>,SNAPTRADE_CONSUMER_KEY=<value>}"
```

> Don't delete `fidelity-pipeline/alpaca`. It's now the only copy of the Alpaca keys.

## Known issues and to-dos

| # | Issue | Status / fix |
|---|---|---|
| 1 | `list_user_accounts` is **deprecated** (a warning shows on every run) | Open. Switch to the SDK's replacement accounts method |
| 2 | SnapTrade keys were plain Lambda environment variables | ✅ **Fixed 2026-11-15.** Moved to `fidelity-pipeline/snaptrade` and tested |
| 3 | `TradingPipelineRole` has far more access than it needs (DynamoDB full, S3 full, Secrets Manager read/write, EC2 trust) | ⏸️ **On hold.** The running EC2 instance `i-01268aa996c1f8237` uses this role. Find out what it is, then stop it or give it its own role. After that, limit the role to `dynamodb:PutItem` on `FidelityHoldings`, `GetSecretValue` on the snaptrade secret and logs, and remove EC2 from the trust policy |
| 4 | No retries, no dead-letter queue, no alerts, so failed snapshots disappear silently | Open. Add retries, an SQS dead-letter queue, and a CloudWatch alarm that notifies through SNS |
| 5 | Alpaca keys were in a plain-text file on the Mac | ✅ **Fixed 2026-11-15.** Moved to `fidelity-pipeline/alpaca` and the file was deleted |
| 6 | Keys were exposed in plain text before the fix | Open. Make new SnapTrade and Alpaca keys, turn off the old ones, and update both secrets |
| 7 | No infrastructure-as-code, so the pipeline can't be rebuilt from code | Open. Recreate the resources with SAM, CDK or Terraform |
| 8 | Nothing in the Lambda writes to `MarketTicks` | Open. It may be written by the EC2 instance. Check, or remove the table |
| 9 | Alpaca phase not built | Open. Add a second Lambda that sends orders to Alpaca **paper** trading first |
| 10 | Python source isn't in version control | Partly fixed. `lambda_function.py` is now in this folder. Next, commit it to git |

## Roadmap (Phase 2: Alpaca)

1. ✅ Alpaca keys are stored in `fidelity-pipeline/alpaca` with the paper URL. Keep using paper trading until the logic is proven. Give the new Lambda's role `GetSecretValue` on this secret only.
2. Build a new Lambda (for example `AlpacaRebalancer`) that reads the latest `FidelityHoldings` snapshot.
3. Add decision logic (mirror the holdings, rebalance, or set alerts) with safeguards: a maximum order size, a market-hours check, and a kill switch.
4. Log orders and fills to DynamoDB, and send failures to SNS.

## Changelog

| Date | Change |
|---|---|
| 2026-11-14 | S3 deploy bucket, Lambda `PullFidelityPortfolio`, `FidelityHoldings` table and `HourlyFidelitySnapshot` schedule created |
| 2026-11-15 | README written from an audit of the live AWS resources |
| 2026-11-15 | SnapTrade keys moved to Secrets Manager. The Lambda now reads `SNAPTRADE_SECRET_ID`; the code was backed up to S3 and tested successfully. `lambda_function.py` was added to this folder |
| 2026-11-15 | Alpaca keys moved to `fidelity-pipeline/alpaca` (paper) and `~/Documents/alpaca keys` deleted. The IAM role fix was paused because EC2 instance `i-01268aa996c1f8237` uses the role |
| 2026-11-15 | SSH on the EC2 server limited to the EC2 Instance Connect range `18.206.107.24/29` (was `0.0.0.0/0`). VPC flow logs turned on (`fl-0effc84b997d0a75e`) |

## Market stream server (EC2)

A second part of the pipeline runs on an EC2 server. Its code is **only on the server** and isn't in this folder yet.

| Setting | Value |
|---|---|
| Instance | `i-01268aa996c1f8237`, name `AlpacaMarketStream` |
| Type / OS | `t3.micro`, Amazon Linux 2023 (x86_64), launched 2026-11-14 |
| Network | Default VPC `vpc-15105c71`, `us-east-1d`, public IP that changes on restart |
| Security group | `launch-wizard-1` (`sg-0c127e823a8142584`). Inbound: TCP 22 from `18.206.107.24/29` (EC2 Instance Connect) only |
| Access | Console **Connect → EC2 Instance Connect** (key pair `TradingPipeline`). Systems Manager isn't installed |
| IAM | Instance profile `TradingPipelineRole` (shared with the Lambda) |
| Disk | 8 GB gp3, **not encrypted**, deleted if the instance is terminated |
| Flow logs | `/vpc/flowlogs/vpc-15105c71` (30-day retention), role `FidelityVpcFlowLogsRole` |

**What it does (inferred, code not reviewed yet):** streams BTC/USD trades from Alpaca's crypto market data feed into the DynamoDB table `MarketTicks` (`symbol`, `timestamp`, `price`, `size`). The only rows so far were written between 4:22 and 4:29 PM PT on 2026-11-14, so the stream may have stopped.

### Undo commands for the EC2 changes

```bash
# Re-open SSH to everyone (only if locked out)
aws ec2 authorize-security-group-ingress --group-id sg-0c127e823a8142584 \
  --ip-permissions '[{"IpProtocol":"tcp","FromPort":22,"ToPort":22,"IpRanges":[{"CidrIp":"0.0.0.0/0"}]}]'

# Remove the flow logs, their role and log group
aws ec2 delete-flow-logs --flow-log-ids fl-0effc84b997d0a75e
aws iam delete-role-policy --role-name FidelityVpcFlowLogsRole --policy-name FlowLogsToCloudWatch
aws iam delete-role --role-name FidelityVpcFlowLogsRole
aws logs delete-log-group --log-group-name /vpc/flowlogs/vpc-15105c71
```

### Open items for the server

- Copy the stream code into this folder and commit it (it's the only copy right now).
- Check whether the stream process is still running.
- Turn on MFA for the IAM user `exerciseuser`.
- Give the server its own least-privilege role (`dynamodb:PutItem` on `MarketTicks`, `GetSecretValue` on the Alpaca secret).
- Encrypt the disk, turn on deletion protection for `MarketTicks`, and add an alarm if ticks stop arriving.
