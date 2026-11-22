# Fidelity Portfolio Pipeline (SnapTrade + Alpaca → AWS)

> **Status (2026-11-21):** All infrastructure is defined in AWS CDK (TypeScript) and deployed by CodePipeline from `main`. Phases 1–5b of [PLAN.md](PLAN.md) are complete. The market stream still runs on EC2 while its Fargate replacement waits to be switched on.
> **Region:** `us-east-1` · **Repo:** private, `github.com/octaviovilla/fidelity-pipeline`

## Overview

The pipeline does four things:

1. **Hourly holdings snapshots.** A Lambda reads the positions in linked **Fidelity** accounts through **SnapTrade** and saves a snapshot to DynamoDB.
2. **Live market prices.** A stream receives real-time trades for 30 US stocks from **Alpaca's** free IEX feed and saves each trade to DynamoDB.
3. **Portfolio valuations.** Every 15 minutes during market hours, a Lambda values the latest holdings with live Alpaca prices.
4. **Data lake.** Each night, a Lambda copies the previous day's data to S3, where it can be queried with Athena. Lake Formation controls who can see what.

The pipeline **never places orders.** Fidelity doesn't allow programmatic trading, and Alpaca is used only for prices.

## Architecture

```
 EventBridge Scheduler                                   SnapTrade ──▶ Fidelity (read-only)
 HourlyFidelitySnapshot ─▶ Lambda PullFidelityPortfolio ─────┘
 (top of every hour PT,          │
  2 retries + DLQ)               ▼
                         DynamoDB FidelityHoldings ─────────┐
                                                             │
 Alpaca IEX websocket ─▶ market stream (EC2 today,           │
 (30 symbols)            Fargate built, 0 tasks)             │
                                 │                           │
                                 ▼                           ▼
                         DynamoDB MarketTicksV2 ─▶ Lambda ValuePortfolio ─▶ DynamoDB PortfolioValuations
                                 │                (every 15 min, 6:00–13:45 PT weekdays)        │
                                 │                                                               │
                                 └───────────────▶ Lambda ExportLake (daily 1:30 AM PT) ◀────────┘
                                                          │
                                                          ▼
                                       S3 lake (curated/<dataset>/dt=YYYY-MM-DD/)
                                                          │
                                       Glue database fidelity_lake ─▶ Athena workgroup "fidelity"
                                       (Lake Formation enforced)
```

## CDK stacks

Everything is deployed by one pipeline stack, `FidelityPipelineStack`, through its `Prod` stage.

| Stack | What it contains | File |
|---|---|---|
| `FidelityPipelineStack` | CodePipeline `FidelityPipeline`: GitHub source, tests, synth, Data stack approval, smoke test, email alerts | `infra/lib/pipeline-stack.ts` |
| `FidelityNetworkStack` | Default VPC lookup and a placeholder resource. Can manage the flow log later (`manageFlowLog`, off) | `infra/lib/network-stack.ts` |
| `FidelityDataStack` | DynamoDB tables `FidelityHoldings`, `MarketTicks` (legacy), `MarketTicksV2`, `PortfolioValuations` | `infra/lib/data-stack.ts` |
| `FidelityIngestStack` | `PullFidelityPortfolio`, `ValuePortfolio`, their roles, schedules, dead-letter queue, alarms and log groups | `infra/lib/ingest-stack.ts` |
| `FidelityStreamStack` | `MarketStreamRole`, its instance profile, and the Fargate cluster, task definition and service | `infra/lib/stream-stack.ts` |
| `FidelityLakeStack` | Lake bucket, `ExportLake`, Glue database and tables, Athena workgroup, Lake Formation settings and grants | `infra/lib/lake-stack.ts` |

Stage wiring: `infra/lib/stage.ts`. App entry point: `infra/bin/fidelity-pipeline.ts`. Tests: `infra/test/fidelity-pipeline.test.ts`.

## Repository layout

```
fidelity-pipeline/
├── README.md · PLAN.md · AWS_AUDIT.md · .gitignore
├── infra/                         CDK app (TypeScript)
│   ├── bin/fidelity-pipeline.ts
│   ├── lib/                       stacks listed above
│   ├── test/fidelity-pipeline.test.ts
│   └── import/                    resource mappings used for the Phase 2 import
├── src/
│   ├── pull_portfolio/            PullFidelityPortfolio Lambda
│   ├── value_portfolio/           ValuePortfolio Lambda
│   ├── export_lake/               ExportLake Lambda
│   └── market_stream/             stream_alpaca.py, Dockerfile, portfolio_valuation.py (local console version)
├── scripts/                       one-off scripts (MarketTicksV2 backfill, account label repair)
└── docs/
    ├── live/                      AWS settings captured before the import
    ├── phase1-drift-check.md · phase2-runbook.md
    └── athena-views/              CREATE VIEW statements (one file per view)
```

## Components

| Component | Name | Purpose |
|---|---|---|
| Lambda | `PullFidelityPortfolio` | Lists accounts with SnapTrade's `list_all_user_accounts` (falls back to `list_user_accounts`), fetches positions and saves a snapshot |
| Lambda | `ValuePortfolio` | Values the latest snapshot with Alpaca prices no more than 15 minutes old; older prices fall back to the snapshot price |
| Lambda | `ExportLake` | Copies one UTC day of all three datasets to S3 as gzipped JSON Lines |
| Stream | `alpaca-stream` on EC2 `AlpacaMarketStream` | Writes each trade to `MarketTicksV2`. Writes to `MarketTicks` are turned off with `LEGACY_TICKS_TABLE=` |
| Stream (standby) | ECS service `market-stream` on cluster `fidelity-stream` | Same code in a container on arm64 Fargate. `STREAM_DESIRED_COUNT = 0` until the switchover |
| Table | `FidelityHoldings` | PK `account_id`, SK `snapshot_time`. Account numbers stored as `****1234` |
| Table | `MarketTicksV2` | PK `symbol`, SK `ts_id` (`<timestamp>#<trade id>`), 90-day TTL, point-in-time recovery, deletion protection |
| Table | `PortfolioValuations` | PK `account_id`, SK `valued_at`, point-in-time recovery, deletion protection |
| Table (legacy) | `MarketTicks` | Frozen since 2026-11-20. Its rows were copied into `MarketTicksV2`. To be retired |
| Lake | S3 `fidelity-lake-<account>-us-east-1` | Private, encrypted, versioned, kept if the stack is deleted |
| Catalog | Glue `fidelity_lake` | Tables `holdings`, `market_ticks`, `portfolio_valuations`, each partitioned by `dt` |
| Query | Athena workgroup `fidelity` | Results in the lake bucket, 10 GB scan limit per query |
| Secrets | `fidelity-pipeline/snaptrade`, `fidelity-pipeline/alpaca` | API keys, read only by the roles that need them |

## Schedules

| Schedule | When (Pacific time) | Runs |
|---|---|---|
| `HourlyFidelitySnapshot` | Top of every hour | `PullFidelityPortfolio`, 2 retries, then the dead-letter queue `fidelity-hourly-snapshot-dlq` |
| `ValuePortfolioMarketHours` | Every 15 min, 6:00 AM–1:45 PM, Mon–Fri | `ValuePortfolio`, 1 retry |
| `ExportLakeDaily` | 1:30 AM daily | `ExportLake` for the previous UTC day, 2 retries |

## IAM roles

Each role is defined in CDK and limited to what its job needs.

| Role | Used by | Can do |
|---|---|---|
| `PullPortfolioRole` | `PullFidelityPortfolio` | Write to `FidelityHoldings`, read the SnapTrade secret, write its own logs |
| `ValuePortfolioRole` | `ValuePortfolio` | Read `FidelityHoldings` and `MarketTicksV2`, write to `PortfolioValuations`, write its own logs |
| `ExportLakeRole` | `ExportLake` | Read the 3 tables, write to the lake's `curated/` folder, write its own logs |
| `MarketStreamRole` | EC2 server (instance profile) and Fargate task | Write to `MarketTicks` and `MarketTicksV2`, read the Alpaca secret |
| `HourlySnapshotSchedulerRole`, `ValuePortfolioSchedulerRole`, `ExportLakeSchedulerRole` | Their schedules | Start their own Lambda only |
| `FidelityLakeFormationDataAccess` | Lake Formation | Read the lake's `curated/` folder |
| `FidelityLakeReader` | Analysts (assumed by anyone in the account) | Query the lake through Athena, **without** the `account_number` column |

## Configuration and credentials

| Name | Where it lives | Notes |
|---|---|---|
| SnapTrade client ID and consumer key | Secrets Manager `fidelity-pipeline/snaptrade` | The Lambda gets the secret name from `SNAPTRADE_SECRET_ID` |
| Alpaca key ID, secret and base URL | Secrets Manager `fidelity-pipeline/alpaca` | The stream reads it at startup (`ALPACA_SECRET_ID`). Paper URL |
| AWS CLI | `~/.aws/credentials` (IAM user `exerciseuser`) | Long-lived keys. Switch to SSO when possible |

> ⚠️ Never commit secret values. `.gitignore` excludes `.env` files, key files, `cdk.context.json`, `cdk.out/` and `node_modules/`.
>
> ⚠️ The SnapTrade and Alpaca keys were stored in plain text before 2026-11-15. **Make new keys in both dashboards, turn off the old ones,** and update the secrets with `aws secretsmanager put-secret-value`. No code changes are needed.

## Making a change

All infrastructure and Lambda code is deployed by the pipeline. **Don't change these resources in the AWS console**, or the code and AWS will drift apart.

```bash
git checkout main && git pull origin main
git checkout -b my-change
cd infra && npm run build && npx jest && npx cdk diff 'FidelityPipelineStack/Prod/*'
cd .. && git add -A && git commit -m "..." && git push -u origin my-change
```

Then open a pull request and merge it. The pipeline:
1. Runs `npm ci`, the build, the tests and `cdk synth` on an arm64 build server.
2. Updates itself if `pipeline-stack.ts` changed.
3. Builds and uploads the Lambda packages and the stream container image.
4. **Waits for your approval** before changing `FidelityDataStack`. Check its change set in CloudFormation first: approve only if no table shows Replace or Remove.
5. Deploys the stacks, then runs `PullFidelityPortfolio` as a smoke test.

Pipeline emails go to the SNS topic `fidelity-pipeline-alerts`, and alarm emails to `fidelity-app-alerts`.

## Running and checking manually

```bash
export AWS_PAGER=""

# Run a snapshot or valuation now
aws lambda invoke --function-name PullFidelityPortfolio out.json && cat out.json
aws lambda invoke --function-name ValuePortfolio out.json && cat out.json

# Export a day to the lake (busy days take over a minute)
aws lambda invoke --function-name ExportLake --cli-read-timeout 900 \
  --cli-binary-format raw-in-base64-out --payload '{"date":"2026-11-20"}' out.json && cat out.json

# Logs
aws logs tail /aws/lambda/PullFidelityPortfolio --since 1h
aws logs tail /ecs/market-stream --since 30m

# Alarm states
aws cloudwatch describe-alarms --query "MetricAlarms[].[AlarmName,StateValue]" --output text

# Pipeline status
aws codepipeline get-pipeline-state --name FidelityPipeline \
  --query "stageStates[].[stageName,latestExecution.status]" --output table
```

On the EC2 server (EC2 console → `AlpacaMarketStream` → Connect → EC2 Instance Connect):

```bash
systemctl is-active alpaca-stream
journalctl -u alpaca-stream --since today --no-pager | grep -c Flushed
```

## Monitoring

| Alarm | Fires when |
|---|---|
| `PullFidelityPortfolio-errors` | The snapshot Lambda errored in the last hour |
| `PullFidelityPortfolio-no-runs` | The snapshot Lambda hasn't run for 2 hours |
| `HourlyFidelitySnapshot-dlq` | A scheduled run failed after its retries |
| `ValuePortfolio-errors` | The valuation Lambda errored in the last hour |
| `ExportLake-errors` | The nightly export failed |

All alarms email `vi.octavio11@gmail.com` through `fidelity-app-alerts`, on alarm and on recovery. Log groups keep 90 days for the Lambdas and 30 days for the Fargate stream.

## Data lake

| Dataset | Source | Rows | S3 path |
|---|---|---|---|
| `holdings` | `FidelityHoldings` | One per position per hourly snapshot | `curated/holdings/dt=YYYY-MM-DD/` |
| `market_ticks` | `MarketTicksV2` | One per trade | `curated/market_ticks/dt=YYYY-MM-DD/` |
| `portfolio_valuations` | `PortfolioValuations` | One per position per valuation run | `curated/portfolio_valuations/dt=YYYY-MM-DD/` |

`dt` is the UTC date. Athena finds each day's folder automatically (partition projection), so no crawler is needed.

**Views** (created by hand from `docs/athena-views/`):

| View | Shows |
|---|---|
| `v_daily_account_value` | Each account's end-of-day value, cost and unrealized gain or loss |
| `v_position_pnl` | Each position at end of day, with gain or loss in dollars and percent |
| `v_daily_ticks` | Open, high, low, close, volume and trade count per symbol per day |
| `v_portfolio_value_intraday` | Total portfolio value at every 15-minute valuation |

**Lake Formation:**
- Admins: `exerciseuser` and the CDK deploy role.
- `exerciseuser` has full access. `FidelityLakeReader` can query everything except `account_number`.
- The old IAM access grant (`IAM_ALLOWED_PRINCIPALS`) was removed from the database, the 3 tables and the 4 views by hand. **If a Glue table or view is ever recreated, remove it again.**
- The **root user can't use Lake Formation.** Sign in to the console as `exerciseuser` to query the lake.

## Market stream server (EC2)

| Setting | Value |
|---|---|
| Instance | `i-01268aa996c1f8237`, name `AlpacaMarketStream`, `t3.micro`, Amazon Linux 2023 |
| Service | systemd `alpaca-stream` running `~/stream_alpaca.py` (same code as `src/market_stream/stream_alpaca.py`) |
| Settings | `/etc/systemd/system/alpaca-stream.service.d/no-legacy.conf` sets `LEGACY_TICKS_TABLE=` |
| IAM | Instance profile `MarketStreamInstanceProfile` (`MarketStreamRole`) |
| Security group | `launch-wizard-1`: inbound TCP 22 from `18.206.107.24/29` (EC2 Instance Connect) only |
| Flow logs | `fl-0effc84b997d0a75e` → `/vpc/flowlogs/vpc-15105c71`, 30 days, role `FidelityVpcFlowLogsRole` |
| Disk | 8 GB gp3, **not encrypted** |

The server will be retired once the Fargate service has run cleanly for a trading day.

**Undo commands for the hand-made EC2 changes:**

```bash
# Re-open SSH to everyone (only if locked out)
aws ec2 authorize-security-group-ingress --group-id sg-0c127e823a8142584 \
  --ip-permissions '[{"IpProtocol":"tcp","FromPort":22,"ToPort":22,"IpRanges":[{"CidrIp":"0.0.0.0/0"}]}]'

# Turn writes to the legacy MarketTicks table back on
sudo rm /etc/systemd/system/alpaca-stream.service.d/no-legacy.conf
sudo systemctl daemon-reload && sudo systemctl restart alpaca-stream
```

## Known issues and to-dos

| # | Item | Status |
|---|---|---|
| 1 | Turn on MFA for `exerciseuser` (Lake Formation admin, console sign-in) | **Open, most important** |
| 2 | Make new SnapTrade and Alpaca keys (old ones were in plain text before 2026-11-15) | Open |
| 3 | Replace `exerciseuser`'s long-lived access keys with SSO | Open |
| 4 | Switch the stream to Fargate: set `STREAM_DESIRED_COUNT = 1`, run alongside EC2 for a trading day | Planned 2026-11-23 |
| 5 | Stop the EC2 stream, then terminate the instance, `launch-wizard-1` and key pair `TradingPipeline` | After step 4 |
| 6 | Narrow `MarketStreamRole` to `MarketTicksV2` only, remove EC2 from its trust policy and the instance profile | After step 5 |
| 7 | Alarm when no trades are saved for 15 minutes during market hours | Open |
| 8 | Delete the old deploy bucket `fidelity-lambda-deploy-24309` | Open |
| 9 | Back up and retire `MarketTicks` | In 1–2 weeks |
| 10 | Optional: Parquet in the lake; create the Athena views from the pipeline | Optional |

## Changelog

| Date | Change |
|---|---|
| 2026-11-14 | Lambda `PullFidelityPortfolio`, `FidelityHoldings`, `HourlyFidelitySnapshot` and the EC2 stream created by hand |
| 2026-11-15 | SnapTrade and Alpaca keys moved to Secrets Manager. SSH limited to EC2 Instance Connect. VPC flow logs on. Stream code copied off the server, and its save and login bugs fixed |
| 2026-11-16 | Phase 1: CDK app written. Phase 2: existing resources imported into CloudFormation. Phase 4: CodePipeline live. Phase 3: narrow IAM roles, retries, dead-letter queue, alarms, 90-day logs. 3e: `list_all_user_accounts` |
| 2026-11-17 | `TradingPipelineRole` deleted. `MarketTicksV2` deployed; stream writes to both tables |
| 2026-11-20 | 467,208 legacy trades copied into `MarketTicksV2`. Legacy writes stopped. `ValuePortfolio` live. Account label bug fixed and repaired. Full account numbers masked everywhere; Phase 2 backups deleted |
| 2026-11-21 | Fargate stream built (0 tasks). Data lake live (S3, `ExportLake`, Glue, Athena). Lake Formation enforced. Athena views created |
