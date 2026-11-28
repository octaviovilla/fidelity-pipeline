# Infrastructure-as-Code, CI/CD and Data Lake Plan

> **Project:** fidelity-pipeline · **Region:** `us-east-1` · **Drafted:** November 15, 2026
> **Decisions:** AWS CDK in **TypeScript** · CI/CD with **AWS CodePipeline** (CDK Pipelines) · Data governance with **Lake Formation**
> **Status:** Plan only. Nothing in AWS has changed.

---

## 1. Goals

1. **Rebuild the pipeline from code.** Every hand-made resource is defined in CDK and managed by CloudFormation.
2. **Don't lose any data or cause downtime.** Existing resources are *imported*, not recreated. The `FidelityHoldings` history and both secrets are kept.
3. **Deploy safely.** Every change goes through git → CodePipeline → a reviewed CloudFormation change set.
4. **Govern the data.** Holdings data is copied into an S3 data lake, listed in Glue, protected by Lake Formation, and queryable in Athena.
5. **Fix the known issues in code:** a least-privilege IAM role, retries, a dead-letter queue, alarms, and replacing the deprecated SnapTrade method.

## 2. Guiding principles

- **Import first, change later.** Phase 2 must leave the resources exactly as they are (`cdk diff` should show no changes). Improvements come in later phases, one at a time.
- **`RemovalPolicy.RETAIN`** on every stateful resource: DynamoDB tables, S3 buckets and secrets. Deleting a stack must never delete data.
- **No secrets in git or in CloudFormation.** The CDK only *refers to* the existing secrets by name and never contains their values.
- **Short-lived credentials.** CodePipeline deploys using CDK bootstrap roles, with no stored access keys. Once the pipeline is running, local deploys are only for emergencies.
- **Small stacks.** Data, compute and the lake are in separate stacks, so changing one can't affect the others.

## 3. Current state (what we're reverse-engineering)

| Resource | Name | Import? | Notes |
|---|---|---|---|
| Lambda | `PullFidelityPortfolio` | ✅ | python3.15, arm64, 128 MB, 30 s. The code is the S3 zip plus local `lambda_function.py` |
| EventBridge Scheduler | `HourlyFidelitySnapshot` | ✅ (`AWS::Scheduler::Schedule` can be imported) | `cron(0 * * * ? *)` America/Los_Angeles, 0 retries |
| Scheduler role | `Amazon_EventBridge_Scheduler_LAMBDA_70c67dd07f` | Replace | Swap for a CDK-managed role in Phase 3 |
| DynamoDB | `FidelityHoldings` | ✅ | PK `account_id`, SK `snapshot_time`, on-demand |
| DynamoDB | `MarketTicks` | ✅ (retain) | Nothing in the Lambda writes to it. Find out what does (§11) |
| S3 | `fidelity-lambda-deploy-24309` | Retire | CDK uses its own asset bucket. Keep it until the move is done, then empty and delete it |
| Secrets | `fidelity-pipeline/snaptrade`, `fidelity-pipeline/alpaca` | Reference only | Use `Secret.fromSecretNameV2`. Don't import them, so CloudFormation never touches the values |
| IAM role | `TradingPipelineRole` | **Don't import** | Shared with EC2 `i-01268aa996c1f8237`. The CDK makes a new role just for the Lambda (§7) |
| Log group | `/aws/lambda/PullFidelityPortfolio` | ✅ | Set a retention period (currently it never expires) |

## 4. Target repository layout

```
fidelity-pipeline/
├── README.md
├── AWS_AUDIT.md
├── PLAN.md                     ← this file
├── .gitignore
├── src/
│   ├── pull_portfolio/
│   │   ├── lambda_function.py  ← moved from repo root
│   │   └── requirements.txt    ← snaptrade-python-sdk==13.2.1
│   └── export_holdings/
│       ├── lambda_function.py  ← new: DynamoDB → S3 Parquet (Phase 5)
│       └── requirements.txt
├── tests/
│   ├── test_pull_portfolio.py  ← pytest + moto, SnapTrade mocked
│   └── test_export_holdings.py
└── infra/                      ← CDK app (TypeScript)
    ├── bin/fidelity-pipeline.ts
    ├── lib/
    │   ├── data-stack.ts       ← DynamoDB tables, lake buckets
    │   ├── ingest-stack.ts     ← Lambda, schedule, roles, DLQ, alarms
    │   ├── lake-stack.ts       ← export Lambda, Glue, Lake Formation, Athena
    │   ├── pipeline-stack.ts   ← CodePipeline (CDK Pipelines)
    │   └── stage.ts            ← groups the app stacks for the pipeline
    ├── test/                   ← Jest snapshot and assertion tests
    ├── cdk.json
    ├── package.json
    └── tsconfig.json
```

## 5. Stack design

| Stack | Contains | Depends on |
|---|---|---|
| `FidelityDataStack` | `FidelityHoldings`, `MarketTicks` (both RETAIN), and the lake bucket + Athena results bucket (Phase 5) | none |
| `FidelityIngestStack` | `PullFidelityPortfolio` Lambda, its least-privilege role, the log group (90-day retention), `HourlyFidelitySnapshot` and its role, an SQS DLQ, CloudWatch alarms, an SNS alert topic | Data stack (table), secrets (by name) |
| `FidelityLakeStack` | Export Lambda + daily schedule, Glue database and tables, Lake Formation settings and permissions, Athena workgroup | Data stack |
| `FidelityPipelineStack` | CodePipeline, source connection, CodeBuild synth/test steps, manual approval | none (deploys the other three) |

Pass values between stacks with ordinary CDK references (e.g. `props.holdingsTable`), not hand-written exports.

---

## 6. Phase 1: CDK app that matches what's running (no AWS changes)

**Steps**
1. `npx cdk init app --language typescript` in `infra/`. Pin `aws-cdk-lib` and the `aws-cdk` CLI to the same version.
2. Move `lambda_function.py` to `src/pull_portfolio/` and add `requirements.txt`.
3. Write `FidelityDataStack` and `FidelityIngestStack` with **exactly** the current settings:
   - Lambda: `new lambda.Runtime('python3.15', lambda.RuntimeFamily.PYTHON)` if the CDK version doesn't have `Runtime.PYTHON_3_15` yet. Use `Architecture.ARM_64`, 128 MB, a 30 s timeout, and the env var `SNAPTRADE_SECRET_ID=fidelity-pipeline/snaptrade`.
   - Bundling: `PythonFunction` (from `@aws-cdk/aws-lambda-python-alpha`), or `Code.fromAsset` with Docker bundling for arm64.
   - Schedule: `scheduler.CfnSchedule` (the L1 construct, so the properties match exactly), `cron(0 * * * ? *)`, `America/Los_Angeles`, `MaximumRetryAttempts: 0`, `MaximumEventAgeInSeconds: 86400`, state ENABLED.
   - Tables: the same keys and on-demand billing, `RemovalPolicy.RETAIN`. In Phase 1, set the table names explicitly so the import can find them.
4. `cdk synth`, then compare the generated templates with the live config (`aws lambda get-function-configuration`, `aws dynamodb describe-table`, `aws scheduler get-schedule`) and fix any differences.
5. Jest tests: assert the key properties (table keys, RETAIN policies, memory, timeout, schedule expression).

**Done when:** `cdk synth` works, the tests pass, and every property matches the live resource. Nothing has been deployed.

## 7. Phase 2: import the existing resources

**Prerequisite:** run `cdk bootstrap aws://<ACCOUNT>/us-east-1` once (creates the CDK toolkit stack and deploy roles).

**Steps**
1. For the import only, temporarily point the Lambda at the **existing** `TradingPipelineRole` with `iam.Role.fromRoleArn(..., { mutable: false })`, so nothing changes during the import.
2. `cdk import FidelityDataStack`. It asks for the physical names: `FidelityHoldings`, `MarketTicks`.
3. `cdk import FidelityIngestStack`, giving `PullFidelityPortfolio`, `HourlyFidelitySnapshot` and the log group.
   - CloudFormation import can't create anything new at the same time. Leave the new resources (DLQ, alarms, SNS) out of this step and add them in Phase 3.
4. `cdk diff`. It **must show no changes**. If it shows any, change the CDK code to match what's running, not the other way round.
5. Run drift detection on both stacks (`aws cloudformation detect-stack-drift`). It should report no drift.

**Done when:** both stacks are `IMPORT_COMPLETE`, there's no drift, `cdk diff` is empty, and the hourly snapshots keep working (check the next `:00` run in the logs).

**Rollback:** remove the resources from the stacks without deleting them. They're RETAIN, so deleting the stacks leaves the resources in place.

## 8. Phase 3: fixes in code (one pull request each)

| PR | Change | Check |
|---|---|---|
| 3a | **A new IAM role for the Lambda only:** `dynamodb:PutItem` on `FidelityHoldings`, `secretsmanager:GetSecretValue` on the snaptrade secret ARN, and logs via the managed basic policy or a scoped inline one. Trusted by `lambda.amazonaws.com` only. **`TradingPipelineRole` stays as it is** for the EC2 server | Invoke once, check the logs for AccessDenied |
| 3b | Scheduler: a CDK-managed role (`lambda:InvokeFunction` on this function only), `MaximumRetryAttempts: 2`, and an SQS DLQ | Remove the old scheduler role once it's unused |
| 3c | Alerts: an SNS topic with email to `vi.octavio11@gmail.com` (or whatever address you choose), alarms on Lambda `Errors ≥ 1` in an hour, DLQ `ApproximateNumberOfMessagesVisible ≥ 1`, and **missing data** (no invocations in 2 hours) | Confirm the SNS subscription email |
| 3d | Log group retention of 90 days | |
| 3e | Replace the deprecated `list_user_accounts` with the SDK's replacement accounts method, and add unit tests | The warning goes away from the logs |
| 3f | Retire `fidelity-lambda-deploy-24309` once CDK assets are being used (keep the `backup/` zip somewhere else first) | |

## 9. Phase 4: CI/CD with CodePipeline

**Approach:** **CDK Pipelines** (`aws-cdk-lib/pipelines`, `CodePipeline` construct). It's self-mutating: the pipeline updates itself when `pipeline-stack.ts` changes.

**Source:**
- **Recommended:** a GitHub repo (owned by `vi.octavio11@gmail.com`) connected through **AWS CodeConnections** (`CodePipelineSource.connection('<owner>/fidelity-pipeline', 'main', { connectionArn })`). You authorize the connection once in the console. There's no token to store.
- **Alternative:** AWS CodeCommit, if it's available in your account. Check that before choosing it.

**Pipeline stages:**

```
Source (main) ──▶ Synth (CodeBuild) ──▶ UpdatePipeline ──▶ Assets ──▶ Deploy "Prod" stage
                    │                                                   │
                    ├─ npm ci && npm test (Jest)                        ├─ change sets for Data → Ingest → Lake
                    ├─ pip install -r requirements-dev.txt              ├─ ManualApprovalStep before Data/Lake changes
                    ├─ pytest (moto, SnapTrade mocked)                  └─ post-deploy: invoke Lambda smoke test,
                    ├─ cfn-nag / cdk-nag checks                             expect statusCode 200
                    └─ npx cdk synth
```

**Details:**
- One account and region (`us-east-1`), one `Prod` stage. You can add a `Dev` stage later in the same account by giving stack names a prefix, or in a second account.
- Turn on `cdk-nag` (`AwsSolutionsChecks`) during synth so security problems fail the build.
- **Manual approval** before any change to stateful stacks (Data, Lake).
- The smoke test uses `ShellStep` / `CodeBuildStep` to invoke the Lambda and check the response. Expect it to add one snapshot per deploy.
- Pull requests: CodePipeline only runs on `main`. For checks on each pull request, either add a small CodeBuild project triggered by pull-request events, or protect the branch and rely on local `npm test`.
- Cost: roughly $1/month per pipeline (V2 charges per minute of runtime, so it'll be close to free at this usage) plus CodeBuild minutes.

**Done when:** a push to `main` deploys automatically, a failing test stops the pipeline, and the smoke test passes.

## 10. Phase 5: data lake with Lake Formation

### 10.1 Getting the data into S3

Lake Formation governs data **in S3**, listed in the Glue Data Catalog. DynamoDB data has to be copied into S3 first.

**Recommended: a daily export Lambda** (`ExportFidelityHoldings`, Python with the AWS SDK for pandas / awswrangler layer):
- Runs daily at 1:00 AM PT on EventBridge Scheduler.
- Reads yesterday's snapshots and **flattens** the nested `positions` list into one row per position.
- Writes Parquet to `s3://fidelity-lake-<acct>/curated/holdings/dt=YYYY-MM-DD/`.
- Leaves out or hashes `account_number`, and keeps only `account_id`.

*Alternative:* DynamoDB **Export to S3** (needs point-in-time recovery turned on, about $0.20/GB/month) plus a Glue job to flatten. That's more moving parts, and the dataset is small, so the Lambda is simpler.

### 10.2 Lake layout

```
s3://fidelity-lake-<acct>/          (SSE-KMS, versioned, block public access, RETAIN)
├── raw/holdings/dt=…/              ← optional: JSON exactly as it was in DynamoDB
└── curated/holdings/dt=…/          ← flattened Parquet, partitioned by date
s3://fidelity-athena-results-<acct>/  (30-day lifecycle)
```

**Curated `holdings` table columns:** `snapshot_time` (timestamp), `account_id`, `account_name`, `symbol`, `description`, `kind`, `units` (double), `price` (double), `cost_basis` (double), `market_value` (computed as units × price), partitioned by `dt`.

### 10.3 Catalog and governance

| Item | CDK construct | Notes |
|---|---|---|
| Glue database `fidelity_lake` | `glue.CfnDatabase` | |
| Glue table `holdings` | `glue.CfnTable` (fixed schema) or a crawler | A fixed schema is more predictable. Use partition projection on `dt` so you don't need a crawler |
| Lake Formation settings | `lakeformation.CfnDataLakeSettings` | Admins: your IAM user/role **and the CDK deploy role** (otherwise later deploys can't manage permissions). Turn off "IAMAllowedPrincipals" defaults for new databases |
| Register the S3 location | `lakeformation.CfnResource` | Use a dedicated data-access role, not the service-linked role, so it can be defined in CDK |
| LF-Tags | `lakeformation.CfnTag` + `CfnTagAssociation` | e.g. `domain=portfolio`, `sensitivity=confidential` on `holdings` |
| Grants | `lakeformation.CfnPrincipalPermissions` | Export Lambda role: `INSERT`/`DESCRIBE` + data location access. Analyst role (you): `SELECT` on `sensitivity=confidential` columns through tag-based access |
| Athena workgroup `fidelity` | `athena.CfnWorkGroup` | Enforced results location, bytes-scanned limit |

**Order matters:** Lake Formation settings → register location → database/table → tags → grants. Use `addDependency` so CloudFormation creates them in this order.

### 10.4 Done when

- `SELECT symbol, SUM(market_value) FROM fidelity_lake.holdings WHERE dt = current_date - interval '1' day GROUP BY 1` works in Athena **as the analyst role**.
- The same query fails for an IAM user that hasn't been granted Lake Formation access.
- The export Lambda runs daily with alarms on errors.

---

## 11. Open questions (answer before or during Phase 1)

1. **EC2 `i-01268aa996c1f8237`:** what is it? Does it write to `MarketTicks`? It affects whether `TradingPipelineRole` can eventually be deleted. *(Doesn't block the plan: Phase 3a makes a new role and leaves this one alone.)*
2. **`MarketTicks`:** keep it, manage it in the CDK, and add it to the lake? Or delete it?
3. **GitHub vs CodeCommit:** confirm you'll create a GitHub repo under `vi.octavio11@gmail.com`.
4. **Alert email:** which address?
5. **`account_number` in the lake:** drop it, hash it, or keep it with column-level Lake Formation restrictions?
6. **Alpaca Phase 2:** mirror, strategy or alerts? This plan leaves room for an `AlpacaStack` but doesn't build one.

## 12. Risks and mitigations

| Risk | Mitigation |
|---|---|
| The import changes or replaces a resource and loses data | RETAIN on everything, `cdk diff` must be empty, review change sets, and back up first (§13) |
| Lambda bundling for arm64 fails on the Mac or in CodeBuild | Use an arm64 CodeBuild image or Docker `--platform linux/arm64`. Compare the zip contents with the current package |
| Lake Formation locks out CloudFormation | Add the CDK deploy role as a Lake Formation admin in the same stack, before any grants |
| The new IAM role is missing a permission | Phase 3a is a separate pull request with a smoke test. Rollback means pointing the Lambda back to `TradingPipelineRole` |
| The pipeline deploys a broken change | Tests and cdk-nag in synth, manual approval for stateful stacks, smoke test after deploy |
| Costs | All on-demand or serverless. Expect a few dollars a month (secrets $0.80, pipeline about $1, KMS key $1, small amounts for S3, Athena and Lambda) |

## 13. Before starting: backups

```bash
# On-demand backup of the holdings table
aws dynamodb create-backup --table-name FidelityHoldings --backup-name pre-cdk-20261115
aws dynamodb create-backup --table-name MarketTicks      --backup-name pre-cdk-20261115

# Save the current configs to the repo (no secrets in them)
aws lambda get-function-configuration --function-name PullFidelityPortfolio > docs/live/lambda.json
aws scheduler get-schedule --name HourlyFidelitySnapshot             > docs/live/schedule.json
aws dynamodb describe-table --table-name FidelityHoldings            > docs/live/holdings-table.json
```
(Remove the account ID from these files before committing.)

## 14. Milestones

| # | Milestone | Rough effort |
|---|---|---|
| M1 | Phase 1 CDK app that matches what's running, plus tests | 1–2 sessions |
| M2 | Phase 2 import complete, no drift | 1 session |
| M3 | Phase 4 pipeline running (moved ahead of the fixes so the Phase 3 changes go through CI/CD) | 1 session |
| M4 | Phase 3 fixes 3a–3f, each through the pipeline | 2–3 sessions |
| M5 | Phase 5 lake: export, Glue, Lake Formation, Athena | 2 sessions |

> **Recommended order:** Phase 1 → 2 → **4** → 3 → 5. Once the pipeline exists, every later change gets tested and approved.

## 15. Prerequisites checklist

- [ ] Kiro terminal access allowed (for `git`, `npm`, `cdk`, `aws`)
- [ ] Node.js 20+ and `npm i -g aws-cdk` installed
- [ ] Docker installed (for Lambda bundling)
- [ ] First git commit made in this folder
- [ ] GitHub repo created and the CodeConnections connection authorized (or CodeCommit confirmed)
- [ ] `cdk bootstrap` run in `us-east-1`
- [ ] DynamoDB backups taken (§13)
- [ ] Open questions in §11 answered

---

## 16. Update: the market stream server (November 15, 2026)

This section updates §3, §5 and §11 now that the EC2 server is identified.

**Answers to §11:**
- **Q1:** `i-01268aa996c1f8237` is `AlpacaMarketStream`, part of the pipeline. It streams Alpaca BTC/USD trades into `MarketTicks`.
- **Q2:** Keep `MarketTicks`. Manage it in `FidelityDataStack` with `deletionProtection: true`, RETAIN and a TTL attribute.

**Already done by hand:** SSH limited to the Instance Connect range, and VPC flow logs on. Add both to the CDK (security group and `ec2.FlowLog`) so the code matches.

**New stack: `FidelityStreamStack`**

| Step | Work |
|---|---|
| S0 | Copy the stream code from the server into `src/market_stream/` and commit it. Note its dependencies and how it's started (systemd, cron, nohup) |
| S1 | Give the server its own role `MarketStreamRole`: `dynamodb:PutItem` on `MarketTicks`, `GetSecretValue` on `fidelity-pipeline/alpaca`, logs. Swap the instance profile, then the Lambda's new role (§8 3a) lets `TradingPipelineRole` be deleted |
| S2 | Containerize the code and run it on **ECS Fargate** (desired count 1, auto-restart, logs to CloudWatch). Run it alongside the EC2 server until ticks match, then stop the server |
| S3 | Alarm when no new `MarketTicks` writes arrive for 10 minutes, sent to the same SNS topic |
| Alt | If Fargate isn't wanted: define the instance in CDK with encrypted disk, the SSM agent, no inbound rules, and the service installed from user data |

Fargate networking: a public subnet with a public IP (no NAT gateway, to keep costs low) and an inbound-free security group, or private subnets with VPC endpoints if cost isn't a concern.

**Updated order:** 1 → 2 → 4 → S0–S1 → 3 → S2–S3 → 5.

**Still open:** Q3 (CodeCommit availability vs GitHub), Q4 (alert email), Q5 (`account_number` in the lake), Q6 (Alpaca trading plan).

---

## 17. Update: November 15, 2026, 11:50 PM PT (supersedes earlier sections where they conflict)

### 17.1 Progress

| Item | Status |
|---|---|
| S0: stream code copied into `src/market_stream/` | ✅ Done (`stream_alpaca.py`, `portfolio_valuation.py`, `alpaca-stream.service`, `requirements.txt`, `PYTHON_VERSION`, `README.md`) |
| Stream fixes: background flush thread, retry on failed writes, flush on shutdown, keys from Secrets Manager | ✅ Deployed to EC2 (2026-11-16 07:20 UTC). **Flush timer not yet confirmed during market hours** |
| SSH limited to EC2 Instance Connect range, VPC flow logs on | ✅ Done by hand. Must be added to CDK |
| Account cleanup (edge-kafka, course leftovers, old keys) | ✅ Done. Nothing deleted was part of this plan |
| First git commit | ❌ Not yet |
| Phase 1: CDK app (Data, Ingest, Network stacks, 28 tests, synth OK) | ✅ Code done on branch `phase-1-cdk`, not deployed. See `docs/phase1-drift-check.md` (add RETAIN to the Lambda and schedule before import) |
| Phase 2: import | ✅ 2026-11-16: table backups taken, `FidelityNetworkStack` deployed, `FidelityDataStack` and `FidelityIngestStack` imported (IMPORT_COMPLETE). `cdk diff` shows only the `BootstrapVersion` parameter; drift IN_SYNC. Live Lambda still runs the pre-CDK zip until the next code deploy |
| Phase 4: CodePipeline | ✅ 2026-11-16: `FidelityPipelineStack` deployed. First run succeeded (Source, Build, UpdatePipeline, Assets, Prod incl. Data approval and smoke test). GitHub via CodeConnections `fidelity-github`; alerts via EventBridge → SNS `fidelity-pipeline-alerts` (CodeStar notification rule failed with "Invalid request", replaced). Lambda code unchanged (CodeSha256 `0OnRG7tF…`, 16 MB): CloudFormation only replaces it when `src/pull_portfolio/` changes |
| Phase 3 (3a–3d) + S1 | ✅ 2026-11-16 via pipeline: `PullPortfolioRole` (Lambda), `HourlySnapshotSchedulerRole`, 2 retries + DLQ `fidelity-hourly-snapshot-dlq`, 3 alarms → SNS `fidelity-app-alerts`, log retention 90 days, `FidelityStreamStack` with `MarketStreamRole`. EC2 `AlpacaMarketStream` swapped to `MarketStreamInstanceProfile` (association `iip-assoc-067bef698ef5ac590`), stream restarted OK. **Open:** confirm trades flush during market hours, then delete `TradingPipelineRole`; 3e (SnapTrade method fix, also first real test of the CDK-built Lambda package); 3f (retire `fidelity-lambda-deploy-24309`) |
| Phase 3e: SnapTrade accounts method | ✅ 2026-11-16 via pipeline: `list_all_user_accounts` (filtered to investment/brokerage, fallback to the old method). First CDK-built Lambda package deployed (CodeSha256 `xZoVN/Hm…`, 16.3 MB). 10:09 PM PT run: 4 of 4 accounts, no deprecation warning |
| Retire `TradingPipelineRole` | ✅ 2026-11-17: stream verified flushing trades with `MarketStreamRole` during market hours, alarms OK. Role last used 2026-11-17 05:42 UTC (before the swap). Instance profile removed, 4 managed policies detached, role deleted. Config backup kept outside the repo in `~/DataEng/role-backup/` |
| §17.5 MarketTicksV2 | ✅ 2026-11-17 to 11-20: table via pipeline (PK `symbol`, SK `ts_id`, 90-day TTL, PITR, deletion protection). Stream dual-wrote for 3 trading days with no errors. `scripts/backfill_marketticks_v2.py` copied 467,208 legacy rows (before 2026-11-18 06:00 UTC) as `<timestamp>#legacy`. `portfolio_valuation.py` reads V2. Legacy writes stopped 2026-11-20 (`LEGACY_TICKS_TABLE=` drop-in on EC2). **Open:** narrow `MarketStreamRole` to V2 only; back up and retire `MarketTicks` |
| §17.6 ValuePortfolio | ✅ 2026-11-20 via pipeline: `ValuePortfolio` Lambda (boto3 only), `ValuePortfolioRole`, schedule `cron(0/15 6-13 ? * MON-FRI *)` PT, error alarm, `PortfolioValuations` table (PITR, deletion protection). First run valued 4 accounts; stale-price fallback confirmed with market closed |
| Account label fix | ✅ 2026-11-20: 3e had read `name`/`number`, but `list_all_user_accounts` returns `display_name`/`masked_account_number`, so snapshots from 2026-11-17 to 11-21 had `Unknown`. Lambda fixed; `scripts/repair_account_labels.py` restored names on those snapshots and valuations. **Decision (Q5 updated):** only the last 4 digits are stored; `--mask-all` masked full numbers in older snapshots. Both Phase 2 backups (`*-pre-cdk-import-20261116`) deleted 2026-11-20, so no full account numbers remain anywhere in AWS |
| S2 Fargate (build) | ✅ 2026-11-21 via pipeline: `src/market_stream/Dockerfile` (arm64, python:3.11-slim, non-root), ECS cluster `fidelity-stream`, service `market-stream` (0.25 vCPU / 0.5 GB, `MarketStreamRole`, public IP, no inbound, min 0 / max 100 %, circuit breaker), logs `/ecs/market-stream` (30 days). Deployed with `STREAM_DESIRED_COUNT = 0`; pipeline now builds assets on arm64 CodeBuild. **Next (S2c, Mon 2026-11-23):** set count to 1, run alongside EC2 for a trading day; **S2d:** stop EC2 stream, then terminate the instance |
| Phase 5a: data lake | ✅ 2026-11-21 via pipeline: `FidelityLakeStack` with bucket `fidelity-lake-<acct>-us-east-1` (private, SSE-S3, versioned, RETAIN), `ExportLake` Lambda (gzipped JSON Lines per dataset per UTC day under `curated/<dataset>/dt=`, daily 1:30 AM PT, error alarm), Glue database `fidelity_lake` with `holdings`, `market_ticks`, `portfolio_valuations` (partition projection on `dt`), Athena workgroup `fidelity` (10 GB scan cap). Backfilled 2026-11-14 to 11-21; Athena queries verified. JSON instead of Parquet to avoid bundling pandas/pyarrow. **Next (5b):** Lake Formation permissions; optional Parquet conversion and Athena views |
| Phase 5b: Lake Formation | ✅ 2026-11-21. Step 1 via pipeline: admins `exerciseuser` + CDK cfn-exec role, `curated/` registered with role `FidelityLakeFormationDataAccess`, owner grants (ALL + grant option), `FidelityLakeReader` role (SELECT on `holdings`/`portfolio_valuations` excluding `account_number`, full `market_ticks`). Step 2 (manual): revoked `IAM_ALLOWED_PRINCIPALS` from `fidelity_lake` and its 3 tables. Verified: owner queries work, ExportLake unaffected, reader query SUCCEEDED and `SELECT account_number` FAILED (COLUMN_NOT_FOUND). Note: a replaced Glue table gets `IAM_ALLOWED_PRINCIPALS` again (account default) and needs the revoke re-run |
| Athena views | ✅ 2026-11-21 (manual, `docs/athena-views/*.sql`): `v_daily_account_value`, `v_position_pnl`, `v_daily_ticks`, `v_portfolio_value_intraday`. None select `account_number`. Numbers verified (cost_basis is per share). `FidelityLakeReader` granted SELECT/DESCRIBE on each; IAM_ALLOWED_PRINCIPALS revoked. Root user can't use Lake Formation; use `exerciseuser` in the console. **Optional:** create views from a pipeline step |
| S2c/S2d Fargate cutover | ✅ 2026-11-24 ~6:57 AM PT: `STREAM_DESIRED_COUNT = 1` via pipeline (build images switched to ECR Public `public.ecr.aws/docker/library/python` after a Docker Hub pull-rate-limit failure). **Side-by-side run impossible:** Alpaca's free plan allows one data connection per account (`connection limit exceeded`), so did a direct handoff: `systemctl stop alpaca-stream` on EC2, Fargate connected on its next retry; SPY trade saved 1 s after check. **Next:** watch the session, then `systemctl disable alpaca-stream`, terminate `AlpacaMarketStream`, delete `launch-wizard-1` and key pair `TradingPipeline`, narrow `MarketStreamRole` (V2 only, no EC2 trust, drop instance profile) |
| S3: missing-trades alarm | ✅ 2026-11-28 via pipeline (branch `stream-no-trades-alarm`, 2 PRs): metric filter on `/ecs/market-stream` counting `"Flushed"` lines (`FidelityPipeline/Stream` namespace), alarm `market-stream-no-trades-flushed` (LESS_THAN_THRESHOLD 1 over 15 min, `treatMissingData: BREACHING`), SNS topic `fidelity-stream-alerts` → `vi.octavio11@gmail.com` (**subscription confirmed pending as of this entry — check and confirm the email**). New `AlarmGate` Lambda + role (scoped to `EnableAlarmActions`/`DisableAlarmActions` on this one alarm ARN only) toggled by 2 EventBridge schedules: enable 6:25 AM PT, disable 1:00 PM PT, **Mon–Fri only**. Alarm's `actionsEnabled` defaults to `false` in code (2nd PR, same branch) so a fresh deploy/replacement doesn't alarm immediately. **Known gaps, not fixed:** (1) no weekend coverage — Sat/Sun ride on Friday's disable state, so a first-ever deploy on a weekend starts in whatever state CloudFormation gives it until the code-level default above; (2) disable-at-close has no buffer (enable has 5 min before open, disable has 0 after close) — reasoned to be safe given the 15-min window, **not verified against live boundary data**. Live alarm was manually silenced via `disable-alarm-actions` during testing on 2026-11-28; Monday 6:25 AM schedule is expected to re-enable it as part of normal operation. |
| EC2/MarketTicks/S3 retirement | ✅ 2026-11-28 via pipeline (branches `narrow-market-stream-role`, `retire-markettics`), plus direct AWS CLI for the irreversible/manual steps. **Pre-check:** Fargate confirmed stable since the 2026-11-24 handoff — same task ID 4 days uninterrupted, only transient self-healing `no close frame received or sent` websocket reconnects (1–5 s each) in the logs, no `connection limit exceeded`/write failures recurring. `MarketTicksV2` row-level continuity across those reconnects was **not independently checked** (explicit call to skip it). `MarketTicks` backed up on-demand (`MarketTicks-pre-retirement-20261128`, confirmed `AVAILABLE`, 85 MB) before anything else. **`MarketStreamRole` narrowed:** trust policy dropped `ec2.amazonaws.com` (ECS-tasks only now), `MarketStreamInstanceProfile` removed, `WriteTicks` policy scoped to `MarketTicksV2` only (live-verified via `aws iam` after deploy — trust policy, instance-profile list, and policy resource all confirmed). **`MarketTicks` table retired:** removed from `FidelityDataStack` (orphaned via existing `RemovalPolicy.RETAIN`, confirmed in `cdk diff` as `*orphan*`, not a delete), deployed, then explicitly deleted with `aws dynamodb delete-table` — confirmed gone via `ResourceNotFoundException`. **EC2 instance, security group, key pair:** found already terminated/gone (`i-01268aa996c1f8237` → `terminated`, `sg-0c127e823a8142584` → already nonexistent) when checked — neither was terminated/deleted in this session; only the key pair `TradingPipeline` was actually deleted here, confirmed via its `KeyPairId` in the response. **Old S3 deploy bucket `fidelity-lambda-deploy-24309` retired:** both objects (`backup/fidelity_lambda_pre_secrets_20261115.zip`, `fidelity_lambda.zip`, ~15.6 MiB each) copied to `archive/fidelity-lambda-deploy-24309-backup/` in the repo working directory (local copy only, not independently redundant) before `aws s3 rm --recursive` + `delete-bucket`; confirmed gone via `NoSuchBucket`. **Still open, unconfirmed in any tracked doc:** `exerciseuser` MFA, SnapTrade/Alpaca key rotation. |
| QuickSight dashboard (`FidelityDashboardStack`) | ✅ 2026-11-28, 3 PRs (`quicksight-dashboard-cdk`, `quicksight-dashboard-catalog-fix`, `quicksight-grants-import`): brought the 4 hand-created QuickSight datasets (`fidelity-daily-account-value`, `-position-pnl`, `-daily-ticks`, `-portfolio-value-intraday`, each with one calculated field) and their Lake Formation access under CDK via `cdk import`. **`AWS::QuickSight::DataSet` import identifier:** compound `[AwsAccountId, DataSetId]`. **`AWS::LakeFormation::PrincipalPermissions` import identifier:** compound `[PrincipalIdentifier, ResourceIdentifier]`, both plain strings — the flattened JSON serialization of the real `Principal`/`Resource` values using PascalCase CloudFormation property names (confirmed via `aws cloudformation describe-type`), not the camelCase CDK construct prop names. **Root cause of a long debugging detour:** QuickSight's own Lake Formation checks evaluate the `arn:aws:quicksight:...:user/default/<user>` principal, never the IAM service role seen in CloudTrail — grants must target the QuickSight user ARN. **A catalog-level grant (`catalog: {}`) could not be expressed through CDK's `any`-typed `ResourceProperty.catalog`** (every value tried — `{}`, `null`, `cdk.Lazy.any()`, a raw property override — failed synth-time or live-deploy validation); left unmanaged in CDK, the original hand-made grant stays in AWS. Both the datasets and the 9 Lake Formation grants need `DeletionPolicy`/`UpdateReplacePolicy: Retain` set explicitly in code (`cdk import` sets it automatically on import, but a diff against code with no explicit policy shows it as a removal). **Live behavior still not understood:** 3 separate deploys of this stack each produced a transient `Internal Failure`/`AlreadyExists`-style error mid-changeset, triggering a stack-level rollback, while every individual resource still landed `UPDATE_COMPLETE` — resolved each time by re-deploying, never root-caused. **Still open:** the `CfnAnalysis`/`CfnDashboard` resources (the actual sheets/visuals) were deliberately deferred as a separate, smaller change — not yet built. |

### 17.2 Corrected resource inventory (replaces §3)

| Resource | Name / ID | Phase 2 action | Stack |
|---|---|---|---|
| Lambda | `PullFidelityPortfolio` | Import | Ingest |
| Schedule | `HourlyFidelitySnapshot` | Import | Ingest |
| Scheduler role | `Amazon_EventBridge_Scheduler_LAMBDA_70c67dd07f` | Replace (3b) | Ingest |
| DynamoDB | `FidelityHoldings` | Import (RETAIN) | Data |
| DynamoDB | `MarketTicks` | Import (RETAIN), then migrate (§17.5) | Data |
| Secret | `fidelity-pipeline/snaptrade` | Reference by name | — |
| Secret | `fidelity-pipeline/alpaca` | Reference by name (used by the stream) | — |
| EC2 instance | `i-01268aa996c1f8237` (`AlpacaMarketStream`) | **Don't import.** Run alongside Fargate, then terminate (S2) | Stream |
| Security group | `sg-0c127e823a8142584` (`launch-wizard-1`) | Don't import; retired with the instance | Stream |
| Key pair | `TradingPipeline` | Keep until the instance is terminated | — |
| IAM role + profile | `TradingPipelineRole` | Don't import. Replace with `PullPortfolioRole` (3a) and `MarketStreamRole` (S1), then delete | Ingest / Stream |
| Flow log | `fl-0effc84b997d0a75e` on default VPC `vpc-15105c71` | Recreate in CDK (`ec2.FlowLog`), then delete the hand-made one | Network |
| Flow log role / log group | `FidelityVpcFlowLogsRole`, `/vpc/flowlogs/vpc-15105c71` | Recreated by `ec2.FlowLog` | Network |
| Log group | `/aws/lambda/PullFidelityPortfolio` | Import, set 90-day retention | Ingest |
| S3 | `fidelity-lambda-deploy-24309` (+ `backup/`) | Retire after CDK assets are in use (3f) | — |
| CDK bootstrap | `CDKToolkit` | Already exists | — |

**New stack:** `FidelityNetworkStack`, which looks up the default VPC (`Vpc.fromLookup({ isDefault: true })`) and owns the flow log. A dedicated VPC isn't needed at this scale.

### 17.3 Corrected repository layout (replaces §4)

```
fidelity-pipeline/
├── README.md · AWS_AUDIT.md · PLAN.md · .gitignore
├── src/
│   ├── pull_portfolio/lambda_function.py      ← move from repo root
│   ├── market_stream/                         ← ✅ exists
│   │   ├── stream_alpaca.py
│   │   ├── Dockerfile                         ← new (S2)
│   │   └── requirements.txt                   ← trim to alpaca-py, boto3
│   ├── portfolio_valuation/lambda_function.py ← new (§17.6)
│   └── export_holdings/lambda_function.py     ← new (Phase 5)
├── tests/
└── infra/
    └── lib/
        ├── network-stack.ts   ← new: default VPC lookup, flow log
        ├── data-stack.ts
        ├── ingest-stack.ts
        ├── stream-stack.ts    ← new: ECS cluster, Fargate service, MarketStreamRole, alarms
        ├── lake-stack.ts
        ├── pipeline-stack.ts
        └── stage.ts
```

### 17.4 Stream on Fargate (expands S1–S3)

| Step | Work | Done when |
|---|---|---|
| S1 | `MarketStreamRole`: `dynamodb:BatchWriteItem`/`PutItem` on the ticks table, `secretsmanager:GetSecretValue` on `fidelity-pipeline/alpaca`. Attach to the EC2 instance profile first (swap role), leaving `TradingPipelineRole` unused by EC2 | Stream logs show flushes after the swap |
| S2a | `Dockerfile`: `python:3.11-slim`, trimmed requirements, `CMD ["python","-u","stream_alpaca.py"]`. Built by `ContainerImage.fromAsset` (`linux/amd64`, or `linux/arm64` for Graviton savings) | Image builds in CodeBuild |
| S2b | `FargateService`: desired 1, **min healthy 0 / max 100** (so two copies never stream at once), 0.25 vCPU / 0.5 GB, public subnet with public IP, security group with **no inbound rules**, task role `MarketStreamRole`, `ALPACA_SECRET_ID` env var, logs `/ecs/market-stream` (30 days), `stopTimeout` 30 s so the shutdown flush finishes | Task running, flushes in logs |
| S2c | Run alongside the EC2 server for **one trading day**, comparing tick counts. Duplicates are harmless (same key = overwrite) | Counts match |
| S2d | `sudo systemctl disable --now alpaca-stream`, wait a day, then terminate the instance and delete `launch-wizard-1` and the `TradingPipeline` key pair | Only Fargate writes ticks |
| S3 | Alarms → SNS: no `Flushed` log lines for 15 min **during market hours** (metric filter + schedule-aware alarm, or a small Lambda check), task count < 1, DynamoDB write throttles > 0 | Test alarm received |

Cost: about $9/month for 0.25 vCPU / 0.5 GB running 24/7 (similar to the t3.micro). Optional saving: scale to 0 outside 6:00 AM–1:30 PM PT on weekdays with scheduled scaling (about $3/month).

### 17.5 `MarketTicks` key migration

Problem: key `symbol` + `timestamp` means two trades in the same microsecond overwrite each other. A table's key can't be changed in place.

1. Create `MarketTicksV2` in the Data stack: PK `symbol`, SK `ts_id` = `"<ISO timestamp>#<trade id>"`, attributes `price`, `size`, `exchange`, `conditions`, `ttl` (epoch seconds, now + 90 days). Turn on deletion protection and point-in-time recovery.
2. Update `stream_alpaca.py` to write `ts_id`, `exchange`, `conditions` and `ttl` from the Alpaca trade object. Make the table name come from `TICKS_TABLE` (already supported).
3. Optional: stream new ticks to the lake with DynamoDB Streams → Lambda → Firehose → S3 (Parquet), instead of daily exports.
4. Copy the old rows with a one-off script (`ts_id = timestamp + "#legacy"`). Then point `portfolio_valuation` at the new table and delete `MarketTicks` once nothing reads it.

Do this **before** Fargate (S2), so the new container writes straight to `MarketTicksV2`.

### 17.6 `portfolio_valuation.py`

Make it a scheduled Lambda `ValuePortfolio` in the Ingest stack:
- Runs every 15 minutes during market hours (`cron(0/15 6-13 ? * MON-FRI *)` America/Los_Angeles) and once after close.
- Query the latest snapshot per account (no full `scan`), get the latest tick per symbol, and mark prices older than 15 minutes as stale.
- Write the result to a new table `PortfolioValuations` (PK `account_id`, SK `valued_at`) and mask the account number.
- Keep the console output as a `--print` option for local runs.
- Role: `Query` on `FidelityHoldings` and the ticks table, `PutItem` on `PortfolioValuations`.

### 17.7 Lake Formation additions (extends §10)

| Dataset | Source | Lake path | Notes |
|---|---|---|---|
| `holdings` | `FidelityHoldings` (daily export) | `curated/holdings/dt=` | As in §10 |
| `market_ticks` | `MarketTicksV2` (daily export, or streaming per §17.5 step 3) | `curated/market_ticks/dt=/symbol=` | Partition projection on `dt` and `symbol`. LF-Tag `sensitivity=public` (market data) |
| `portfolio_valuations` | `PortfolioValuations` (daily export) | `curated/portfolio_valuations/dt=` | LF-Tag `sensitivity=confidential` |

- Athena views: `v_daily_portfolio_value` (latest valuation per account per day) and `v_position_pnl` (holdings joined with the day's last tick).
- Lake Formation grants: you get `SELECT` on everything. Any future analyst role gets `market_ticks` only, unless granted `sensitivity=confidential`.
- `account_number` is never written to the lake; only `account_id`. This answers Q5 unless you want otherwise.

### 17.8 Updated order

1. **Prerequisites:** first git commit, Kiro terminal access, `cdk bootstrap` (already done: `CDKToolkit` exists)
2. **Phase 1:** CDK app matching what's running, including `FidelityNetworkStack`
3. **Phase 2:** import the Data and Ingest resources
4. **Phase 4:** CodePipeline
5. **S1:** `MarketStreamRole` on EC2 · **Phase 3** fixes (3a–3f) · retire `TradingPipelineRole`
6. **§17.5:** `MarketTicksV2`
7. **S2–S3:** stream on Fargate, retire EC2
8. **§17.6:** `ValuePortfolio` Lambda
9. **Phase 5 + §17.7:** data lake

### 17.9 Still open

- **Q3:** ✅ **GitHub** (owned by `vi.octavio11@gmail.com`), connected to CodePipeline through AWS CodeConnections
- **Q4:** ✅ Alerts go to `vi.octavio11@gmail.com` (SNS email subscription)
- **Q5:** ✅ **Keep `account_number` in the lake, restricted.** Overrides the §17.7 note. Write it to `holdings` and `portfolio_valuations`, and use Lake Formation **column-level permissions** (or an LF-Tag `sensitivity=restricted` on that column) so only your admin principal can `SELECT` it. Every other grant excludes the column. Never log it, and mask it in console output.
- **Q6:** ✅ **Alpaca stays as is:** live prices only, no trading and no alerts for now. No Alpaca trading stack. Revisit later.
