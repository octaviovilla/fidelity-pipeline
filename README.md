# Fidelity Portfolio Pipeline (SnapTrade + Alpaca → AWS)

> **Status (2026-11-30):** All infrastructure is defined in AWS CDK (TypeScript) and deployed by CodePipeline from `main`. The core pipeline (Phases 1–5b of [PLAN.md](PLAN.md)) is unchanged: SnapTrade snapshots, the Alpaca stream on Fargate, valuations, the nightly data lake and QuickSight. **New since 2026-11-29 ([PLAN_KAFKA_EKS.md](PLAN_KAFKA_EKS.md)):** the live stream also publishes every trade to Kafka (MSK Provisioned, 3 brokers); a consumer on EKS validates them and writes raw ticks to a separate S3 bucket, the newest price per symbol to `LatestPrices` and rejects to `TicksDeadLetter`; a scheduled job merges the raw ticks into an Apache Iceberg table queryable in Athena. DynamoDB `MarketTicksV2` is still written only by the stream.
> **Region:** `us-east-1` · **Repo:** private, `github.com/octaviovilla/fidelity-pipeline`

## Overview

The pipeline does four things:

1. **Hourly holdings snapshots.** A Lambda reads the positions in linked **Fidelity** accounts through **SnapTrade** and saves a snapshot to DynamoDB.
2. **Live market prices.** A stream receives real-time trades for 30 US stocks from **Alpaca's** free IEX feed and saves each trade to DynamoDB.
3. **Portfolio valuations.** Every 15 minutes during market hours, a Lambda values the latest holdings with live Alpaca prices.
4. **Data lake.** Each night, a Lambda copies the previous day's data to S3, where it can be queried with Athena. Lake Formation controls who can see what.
5. **Real-time tick feed (Kafka + EKS).** The stream also publishes each trade to a Kafka topic. A consumer on EKS validates it and writes it to a separate S3 bucket within ~5 minutes, keeps the latest price per symbol in DynamoDB, and records rejected records. Every 15 minutes in market hours, a Lambda merges the new files into an Iceberg table.

The pipeline **never places orders.** Fidelity doesn't allow programmatic trading, and Alpaca is used only for prices.

## Architecture

```
 EventBridge Scheduler                                   SnapTrade ──▶ Fidelity (read-only)
 HourlyFidelitySnapshot ─▶ Lambda PullFidelityPortfolio ─────┘
 (top of every hour PT,          │
  2 retries + DLQ)               ▼
                         DynamoDB FidelityHoldings ─────────┐
                                                             │
 Alpaca IEX websocket ─▶ market stream (Fargate, cluster     │
 (30 symbols)            fidelity-stream; sole writer        │
                         since 2026-11-24, EC2 retired)       │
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

**Real-time path (added 2026-11-29/30):**

```
market-stream (Fargate) ──▶ DynamoDB MarketTicksV2          (unchanged, still the source of truth)
        │  after each successful DynamoDB flush (best effort, never blocks DynamoDB)
        ▼
MSK Provisioned fidelity-ticks (3 × kafka.t3.small, IAM auth, port 9098)
        │  topic market-ticks: 6 partitions, keyed by symbol, 3 copies each
        ▼
EKS fidelity-eks · Deployment ticks-consumer (group ticks-processor, HPA 1–4 pods)
        │  validates every record (validation.py)
        ├──▶ S3 fidelity-ticks-stream-<account>-us-east-1/raw/ticks/dt=…/hour=…/   (gzipped JSON, ~5 min)
        ├──▶ DynamoDB LatestPrices     (newest trade per symbol; conditional writes)
        └──▶ DynamoDB TicksDeadLetter + S3 rejected/   (records that failed validation)
                                │
                                ▼  IcebergMerge Lambda, every 15 min 6:00 AM–1:45 PM PT weekdays
                     Iceberg table fidelity_stream.market_ticks (Parquet + zstd, day(ts))
                     → Athena workgroup fidelity-stream
```

Kafka and EKS bill by the hour (~$0.28/hour together, estimated); see "Running the Kafka + EKS extension" below. The stream bucket, the two tables and the Iceberg stack are retained and stay when Kafka and EKS are torn down.

## CDK stacks

Everything is deployed by one pipeline stack, `FidelityPipelineStack`, through its `Prod` stage.

| Stack | What it contains | File |
|---|---|---|
| `FidelityPipelineStack` | CodePipeline `FidelityPipeline`: GitHub source, tests, synth, Data stack approval, smoke test, email alerts | `infra/lib/pipeline-stack.ts` |
| `FidelityNetworkStack` | Default VPC lookup and a placeholder resource. Can manage the flow log later (`manageFlowLog`, off) | `infra/lib/network-stack.ts` |
| `FidelityDataStack` | DynamoDB tables `FidelityHoldings`, `MarketTicksV2`, `PortfolioValuations` (legacy `MarketTicks` retired 2026-11-28) | `infra/lib/data-stack.ts` |
| `FidelityIngestStack` | `PullFidelityPortfolio`, `ValuePortfolio`, their roles, schedules, dead-letter queue, alarms and log groups | `infra/lib/ingest-stack.ts` |
| `FidelityStreamStack` | `MarketStreamRole` (ECS-tasks only, no EC2 trust or instance profile since 2026-11-28), the Fargate cluster/task definition/service, the missing-trades alarm, and the `AlarmGate` Lambda + schedules that gate it to market hours. When `mskBootstrapServers` is set in `infra/cdk.json`, also the Kafka producer permission, the Kafka security group and `MSK_BOOTSTRAP_SERVERS` on the task | `infra/lib/stream-stack.ts` |
| `FidelityLakeStack` | Lake bucket, `ExportLake`, Glue database and tables, Athena workgroup, Lake Formation settings and grants | `infra/lib/lake-stack.ts` |
| `FidelityKafkaStack` | MSK Provisioned cluster `fidelity-ticks` (3 × `kafka.t3.small`, Kafka 3.9.x, IAM auth, TLS), client security group `fidelity-kafka-clients`, reusable producer/consumer/admin/monitor IAM statements. **Bills hourly** | `infra/lib/kafka-stack.ts` |
| `FidelityEksStack` | EKS cluster `fidelity-eks` (managed node group, 1–2 × `t4g.small`), add-ons incl. `metrics-server` and Pod Identity, access entry for `exerciseuser`, 9098 rule into Kafka, 4 pod roles, ECR repos `fidelity/ticks-consumer` and `fidelity/ticks-replay`. **Bills hourly** | `infra/lib/eks-stack.ts` |
| `FidelityStreamStorageStack` | Stream bucket `fidelity-ticks-stream-<account>-us-east-1`, DynamoDB `LatestPrices` and `TicksDeadLetter`. All retained; nothing hourly | `infra/lib/stream-storage-stack.ts` |
| `FidelityStreamIcebergStack` | Glue database `fidelity_stream` and raw table, Athena workgroup `fidelity-stream` (engine v3), `IcebergMerge` Lambda and its schedules. Nothing hourly | `infra/lib/stream-iceberg-stack.ts` |

Stage wiring: `infra/lib/stage.ts`. App entry point: `infra/bin/fidelity-pipeline.ts`. Tests: `infra/test/fidelity-pipeline.test.ts`.

## Repository layout

```
fidelity-pipeline/
├── README.md · PLAN.md · PLAN_KAFKA_EKS.md · AWS_AUDIT.md · .gitignore
├── infra/                         CDK app (TypeScript)
│   ├── bin/fidelity-pipeline.ts
│   ├── lib/                       stacks listed above
│   └── test/                      fidelity-pipeline, kafka-stack, stream-kafka, stream-storage-stack, stream-iceberg-stack tests
├── src/
│   ├── pull_portfolio/            PullFidelityPortfolio Lambda
│   ├── value_portfolio/           ValuePortfolio Lambda
│   ├── export_lake/               ExportLake Lambda
│   ├── market_stream/             stream_alpaca.py, kafka_publisher.py, Dockerfile, portfolio_valuation.py (local console version)
│   ├── ticks_consumer/            consumer.py, validation.py, create_topic.py, lag_check.py, msk_auth.py, Dockerfile, tests/
│   └── iceberg_merge/             IcebergMerge Lambda (Athena MERGE INTO / OPTIMIZE / VACUUM)
├── k8s/                           kustomize manifests: namespace, service accounts, consumer Deployment, HPA; jobs/{create-topic,replay,lag-check}
├── scripts/                       replay_market_ticks.py (+ replay.Dockerfile), demo_deploy.sh, demo_teardown.sh, demo_budget.sh
└── docs/
    ├── live/                      AWS settings captured before the import
    ├── athena-views/              CREATE VIEW statements (one file per view)
    └── evidence/                  lag-check logs and HPA output from the Kafka + EKS demo runs
```

## Components

| Component | Name | Purpose |
|---|---|---|
| Lambda | `PullFidelityPortfolio` | Lists accounts with SnapTrade's `list_all_user_accounts` (falls back to `list_user_accounts`), fetches positions and saves a snapshot |
| Lambda | `ValuePortfolio` | Values the latest snapshot with Alpaca prices no more than 15 minutes old; older prices fall back to the snapshot price |
| Lambda | `ExportLake` | Copies one UTC day of all three datasets to S3 as gzipped JSON Lines |
| Stream | ECS service `market-stream` on cluster `fidelity-stream` | Same `stream_alpaca.py` code in a container on arm64 Fargate, `STREAM_DESIRED_COUNT = 1`. Sole writer to `MarketTicksV2` since the 2026-11-24 handoff (EC2 `AlpacaMarketStream` is retired) |
| Table | `FidelityHoldings` | PK `account_id`, SK `snapshot_time`. Account numbers stored as `****1234` |
| Table | `MarketTicksV2` | PK `symbol`, SK `ts_id` (`<timestamp>#<trade id>`), 90-day TTL, point-in-time recovery, deletion protection |
| Table | `PortfolioValuations` | PK `account_id`, SK `valued_at`, point-in-time recovery, deletion protection |
| Lake | S3 `fidelity-lake-<account>-us-east-1` | Private, encrypted, versioned, kept if the stack is deleted |
| Catalog | Glue `fidelity_lake` | Tables `holdings`, `market_ticks`, `portfolio_valuations`, each partitioned by `dt` |
| Query | Athena workgroup `fidelity` | Results in the lake bucket, 10 GB scan limit per query |
| Secrets | `fidelity-pipeline/snaptrade`, `fidelity-pipeline/alpaca` | API keys, read only by the roles that need them |
| Kafka | MSK `fidelity-ticks`, topic `market-ticks` | 3 brokers (one per AZ: `us-east-1a/b/c`), 6 partitions keyed by `symbol`, 3 copies each. Created by the `create-topic` Job, not CDK |
| Consumer | EKS Deployment `ticks-consumer` (namespace `fidelity`) | Group `ticks-processor`, 1–4 pods (HPA at 70% of a 100m CPU request). Commits Kafka offsets only after its S3/DynamoDB writes succeed |
| Bucket | S3 `fidelity-ticks-stream-<account>-us-east-1` | `raw/ticks/` (validated ticks), `rejected/`, `iceberg/`, `athena-results/`. Retained, versioned, not the data lake |
| Table | `LatestPrices` | PK `symbol`. Newest trade per symbol; a conditional write only replaces an older trade, so replays can't overwrite it |
| Table | `TicksDeadLetter` | PK `source_partition`, SK `offset`, 30-day TTL. Records that failed validation, with the reason |
| Iceberg | `fidelity_stream.market_ticks` | Parquet + zstd, partitioned by `day(ts)`. Insert-only `MERGE INTO` on `symbol` + `ts_id`, so re-runs and replays add no duplicates |

## Schedules

| Schedule | When (Pacific time) | Runs |
|---|---|---|
| `HourlyFidelitySnapshot` | Top of every hour | `PullFidelityPortfolio`, 2 retries, then the dead-letter queue `fidelity-hourly-snapshot-dlq` |
| `ValuePortfolioMarketHours` | Every 15 min, 6:00 AM–1:45 PM, Mon–Fri | `ValuePortfolio`, 1 retry |
| `ExportLakeDaily` | 1:30 AM daily | `ExportLake` for the previous UTC day, 2 retries |
| `IcebergMergeMarketHours` | Every 15 min, 6:00 AM–1:45 PM, Mon–Fri | `IcebergMerge` merges today's and yesterday's raw ticks into the Iceberg table, 1 retry |
| `IcebergMaintainNightly` | 2:00 AM daily | `IcebergMerge` runs `OPTIMIZE` (merge small files) then `VACUUM` (expire old snapshots) |

## IAM roles

Each role is defined in CDK and limited to what its job needs.

| Role | Used by | Can do |
|---|---|---|
| `PullPortfolioRole` | `PullFidelityPortfolio` | Write to `FidelityHoldings`, read the SnapTrade secret, write its own logs |
| `ValuePortfolioRole` | `ValuePortfolio` | Read `FidelityHoldings` and `MarketTicksV2`, write to `PortfolioValuations`, write its own logs |
| `ExportLakeRole` | `ExportLake` | Read the 3 tables, write to the lake's `curated/` folder, write its own logs |
| `MarketStreamRole` | Fargate task only (`ecs-tasks.amazonaws.com`; EC2 trust and instance profile removed 2026-11-28) | Write to `MarketTicksV2` only (legacy `MarketTicks` access removed), read the Alpaca secret. With Kafka on: `kafka-cluster:Connect`/`DescribeTopic`/`WriteData` on `market-ticks` only (no read, no consumer groups) |
| `AlarmGateRole` | `AlarmGate` Lambda | `cloudwatch:EnableAlarmActions`/`DisableAlarmActions` on the `market-stream-no-trades-flushed` alarm only |
| `TicksConsumerPodRole` | EKS `ticks-consumer` (Pod Identity) | Read `market-ticks` as group `ticks-processor`; `s3:PutObject` on `raw/ticks/*` and `rejected/*` in the stream bucket; write `LatestPrices` and `TicksDeadLetter`. **No** `MarketTicksV2` access |
| `TicksReplayPodRole` | `replay` Job | Read the lake's `curated/market_ticks/`; write to `market-ticks` |
| `KafkaAdminPodRole` | `create-topic` Job | Create the `market-ticks` topic only |
| `TicksLagCheckPodRole` | `lag-check` Job | Describe the topic and the `ticks-processor` group (read-only) |
| `FidelityEksClusterRole`, `FidelityEksNodeRole` | EKS control plane and nodes | AWS-managed EKS policies; the node role has no data access |
| `IcebergMergeRole` | `IcebergMerge` Lambda | Athena in workgroup `fidelity-stream` only; Glue on `fidelity_stream`; read `raw/ticks/`, write `iceberg/` and `athena-results/` in the stream bucket. No data-lake access |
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

# Count flushed trades / scan for stream errors over the last few days
aws logs tail /ecs/market-stream --since 4d --format short | grep -c Flushed
aws logs tail /ecs/market-stream --since 4d --format short | grep -iE "error|exception|connection limit"

# Alarm states
aws cloudwatch describe-alarms --query "MetricAlarms[].[AlarmName,StateValue]" --output text

# Pipeline status
aws codepipeline get-pipeline-state --name FidelityPipeline \
  --query "stageStates[].[stageName,latestExecution.status]" --output table
```

## Running the Kafka + EKS extension

The MSK and EKS clusters bill by the hour whether or not data flows (~$0.28/hour together with 2 nodes, estimated; MSK `t3.small` rate not yet confirmed on AWS's pricing page). A $5/month AWS Budgets alert (`fidelity-kafka-eks-demo`, `scripts/demo_budget.sh`) covers MSK and EKS; raise it if the clusters stay up.

```bash
# After CodePipeline deploys FidelityKafkaStack and FidelityEksStack:
aws eks update-nodegroup-config --cluster-name fidelity-eks --nodegroup-name fidelity-consumers \
  --scaling-config minSize=1,maxSize=2,desiredSize=2        # 1 node can't fit a replay
TAG=v<N> scripts/demo_deploy.sh            # build/push images, apply k8s/, create the topic
TAG=v<N> scripts/demo_deploy.sh replay     # also start the lag check and a replay from the lake
kubectl -n fidelity logs -f job/lag-check  # partition owners and lag every 30 s
```

- **Always use a new `TAG`.** Nodes cache images by tag, so reusing one can run an old image.
- **Replay:** `k8s/jobs/replay/job.yaml` replays one day (`--days`) with 512 Mi / 900 Mi memory; five days doesn't fit a `t4g.small`.
- **Iceberg backfill** after a replay of an older day:
  ```bash
  aws lambda invoke --function-name IcebergMerge --cli-binary-format raw-in-base64-out \
    --payload '{"action":"merge","start_dt":"2026-11-24","end_dt":"2026-11-24"}' out.json
  ```
- **Live publishing (Phase 2)** is on when `mskBootstrapServers` in `infra/cdk.json` is set (`aws kafka get-bootstrap-brokers … --query BootstrapBrokerStringSaslIam`). Kafka problems never stop DynamoDB writes; the stream logs `Kafka unavailable` and retries once a minute.

**Teardown, in this order** (stack exports block any other order):
1. Empty `mskBootstrapServers` in `infra/cdk.json`, merge, wait for the pipeline. The stream stops publishing and drops its reference to the Kafka stack.
2. Save evidence: `kubectl -n fidelity logs job/lag-check > docs/evidence/lag-$(date +%F).log`.
3. `scripts/demo_teardown.sh` (deletes EKS, then Kafka, and confirms both clusters are gone).
4. Remove `FidelityKafkaStack` and `FidelityEksStack` from `infra/lib/stage.ts` and merge, so the pipeline doesn't recreate them. Removing them from `stage.ts` alone does **not** delete them.

The stream bucket, `LatestPrices`, `TicksDeadLetter` and the Iceberg stack stay deployed.

## Monitoring

| Alarm | Fires when |
|---|---|
| `PullFidelityPortfolio-errors` | The snapshot Lambda errored in the last hour |
| `PullFidelityPortfolio-no-runs` | The snapshot Lambda hasn't run for 2 hours |
| `HourlyFidelitySnapshot-dlq` | A scheduled run failed after its retries |
| `ValuePortfolio-errors` | The valuation Lambda errored in the last hour |
| `ExportLake-errors` | The nightly export failed |
| `market-stream-no-trades-flushed` | No `Flushed` log lines from the stream for 15 min. Actions are enabled/disabled by `AlarmGate` on a Mon–Fri schedule (6:25 AM PT enable, 1:00 PM PT disable) so it only pages during market hours; **no weekend coverage and no buffer after close** |

All alarms email `vi.octavio11@gmail.com` through `fidelity-app-alerts`, on alarm and on recovery. Log groups keep 90 days for the Lambdas and 30 days for the Fargate stream.

**Kafka + EKS:** no CloudWatch alarms yet. Check by hand:

```bash
kubectl -n fidelity get pods,hpa                                    # consumer pods and autoscaler
kubectl -n fidelity logs deploy/ticks-consumer --tail=5             # "Flushed N ticks to s3://…" every ~5 min
aws logs tail /ecs/market-stream --since 10m | grep -i kafka        # "Kafka publishing enabled", no warnings
aws logs tail /aws/lambda/IcebergMerge --since 1h                   # merge runs
aws dynamodb scan --table-name TicksDeadLetter --select COUNT       # rejected records
```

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

**Real-time tick data (separate from the lake):** Glue database `fidelity_stream` (`raw_ticks`, `market_ticks`) in the stream bucket, queried in Athena workgroup `fidelity-stream`. Not registered with Lake Formation; access is by IAM. Querying it:

```sql
SELECT symbol, count(*), min(ts), max(ts) FROM fidelity_stream.market_ticks
WHERE ts >= current_date GROUP BY 1 ORDER BY 2 DESC;
```

## Market stream server (EC2) — retired 2026-11-28

Until 2026-11-24 the stream ran on an EC2 instance; Fargate has been the sole writer since. On 2026-11-28 the instance, its security group and key pair were retired entirely:

| Setting | Final value (now retired) |
|---|---|
| Instance | `i-01268aa996c1f8237`, name `AlpacaMarketStream`, `t3.micro` — **terminated** |
| Security group | `launch-wizard-1` (`sg-0c127e823a8142584`) — **deleted** |
| Key pair | `TradingPipeline` — **deleted** |
| IAM | Instance profile `MarketStreamInstanceProfile` — **removed from CDK and destroyed**; `MarketStreamRole` no longer trusts `ec2.amazonaws.com` |

There is no undo for this section anymore — the instance, security group and key pair are gone with no snapshot taken (the Fargate stream had already been the sole writer for 4 days with no gaps before this was done, and nothing on the instance held state that wasn't already in DynamoDB/S3). Flow logs (`fl-0effc84b997d0a75e`) stop recording for this instance now that it no longer exists; the flow log resource itself is unrelated to the instance's lifecycle and is unaffected.

## Known issues and to-dos

| # | Item | Status |
|---|---|---|
| 1 | Turn on MFA for `exerciseuser` (Lake Formation admin, console sign-in) | **Open, most important** |
| 2 | Make new SnapTrade and Alpaca keys (old ones were in plain text before 2026-11-15) | Open |
| 3 | Replace `exerciseuser`'s long-lived access keys with SSO | Open |
| 4 | Switch the stream to Fargate (direct handoff, not side-by-side — Alpaca's free plan allows only 1 live connection per account) | ✅ 2026-11-24 |
| 5 | Stop the EC2 stream, then terminate the instance, `launch-wizard-1` and key pair `TradingPipeline` | ✅ 2026-11-28 |
| 6 | Narrow `MarketStreamRole` to `MarketTicksV2` only, remove EC2 from its trust policy and the instance profile | ✅ 2026-11-28 |
| 7 | Alarm when no trades are saved for 15 minutes during market hours | ✅ 2026-11-28 (gated to market hours by `AlarmGate`; known gaps — no weekend coverage, no buffer after close, see [PLAN.md](PLAN.md)) |
| 8 | Delete the old deploy bucket `fidelity-lambda-deploy-24309` | ✅ 2026-11-28 (contents archived to `archive/fidelity-lambda-deploy-24309-backup/` first) |
| 9 | Back up and retire `MarketTicks` | ✅ 2026-11-28 (backup `MarketTicks-pre-retirement-20261128`, then deleted) |
| 10 | Optional: Parquet in the lake; create the Athena views from the pipeline | Optional |
| 11 | Confirm the `fidelity-stream-alerts` SNS email subscription (`vi.octavio11@gmail.com`) | Check — was `PendingConfirmation` as of 2026-11-28 |
| 12 | `ValuePortfolio` still queries `MarketTicksV2` per symbol; switch it to read `LatestPrices` | Open |
| 13 | EKS node group is 1 node in code but 2 in AWS (scaled by hand); no cluster autoscaler, so nodes don't scale with pods | Open |
| 14 | `SIMULATED_WORK_MS` is `"2"` in `k8s/deployment.yaml` (demo CPU load); set to `"0"` for live-only running | Open |
| 15 | Hot partition: one `market-ticks` partition held ~40% of a replay (symbol keying), so drain time is set by one consumer | Known; more partitions or a different key would fix it |
| 16 | No CloudWatch alarms for the Kafka path (consumer lag, consumer down, `IcebergMerge` errors) | Open |
| 17 | Replays write `source: replay` rows into the stream bucket and `LatestPrices` only if newer; replays before 2026-11-30 also overwrote rows in `MarketTicksV2` (same values) | Noted |

## Changelog

| Date | Change |
|---|---|
| 2026-11-14 | Lambda `PullFidelityPortfolio`, `FidelityHoldings`, `HourlyFidelitySnapshot` and the EC2 stream created by hand |
| 2026-11-15 | SnapTrade and Alpaca keys moved to Secrets Manager. SSH limited to EC2 Instance Connect. VPC flow logs on. Stream code copied off the server, and its save and login bugs fixed |
| 2026-11-16 | Phase 1: CDK app written. Phase 2: existing resources imported into CloudFormation. Phase 4: CodePipeline live. Phase 3: narrow IAM roles, retries, dead-letter queue, alarms, 90-day logs. 3e: `list_all_user_accounts` |
| 2026-11-17 | `TradingPipelineRole` deleted. `MarketTicksV2` deployed; stream writes to both tables |
| 2026-11-20 | 467,208 legacy trades copied into `MarketTicksV2`. Legacy writes stopped. `ValuePortfolio` live. Account label bug fixed and repaired. Full account numbers masked everywhere; Phase 2 backups deleted |
| 2026-11-21 | Fargate stream built (0 tasks). Data lake live (S3, `ExportLake`, Glue, Athena). Lake Formation enforced. Athena views created |
| 2026-11-24 | Stream cut over to Fargate (`STREAM_DESIRED_COUNT = 1`), via a direct EC2→Fargate handoff rather than a side-by-side run (Alpaca's free plan allows only 1 live data connection per account). Build images switched to the ECR Public mirror after a Docker Hub pull-rate-limit failure |
| 2026-11-29 | Kafka + EKS extension ([PLAN_KAFKA_EKS.md](PLAN_KAFKA_EKS.md)): MSK Serverless + EKS deployed by the pipeline; first replay of 247,026 Nov 24 ticks (lag climbed, HPA 1→4 pods, drained). Fixed during the run: Kafka security group needed a 9098 inbound rule; topic/group IAM ARNs must replace `cluster/` with `topic/`/`group/`; replay image needed `kafka-python` pinned to 2.0.2; one node couldn't fit the replay. Switched to MSK Provisioned (3 × `kafka.t3.small`) after confirming Serverless's $0.75/cluster-hour fee |
| 2026-11-30 | Replay on the provisioned cluster: 247,026 rows, 3 copies of each partition on the 3 brokers, HPA 2→4 pods, one hot partition set the drain time. Phase 2: stream publishes to Kafka after each DynamoDB flush. Consumer stops writing `MarketTicksV2` (live trades were written twice) and writes the stream bucket, `LatestPrices` and `TicksDeadLetter` instead. New `FidelityStreamStorageStack` and `FidelityStreamIcebergStack` (Iceberg table + 15-minute merge). Fixed: stream `.dockerignore` excluded `kafka_publisher.py` |
| 2026-11-28 | Missing-trades alarm added (`market-stream-no-trades-flushed`), gated to market hours by a new `AlarmGate` Lambda + schedules. `MarketStreamRole` narrowed off EC2 (trust policy, instance profile, legacy `MarketTicks` write access all removed). `MarketTicks` backed up then deleted. EC2 instance `AlpacaMarketStream`, its security group and key pair retired. Old deploy bucket `fidelity-lambda-deploy-24309` emptied (contents archived locally) and deleted |
