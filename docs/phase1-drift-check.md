# Phase 1: CDK vs live drift check

> Generated November 16, 2026 by comparing `infra/cdk.out/*.template.json` (from `cdk synth`) with the live settings in `docs/live/*.json`. Nothing was deployed. Account ID shown as `[ACCOUNT]`.

**Result: 37 properties match. 0 mismatches. 2 changes are required before Phase 2 (see "Must fix before import").**

## FidelityDataStack

| Resource | Property | Live | CDK | Match |
|---|---|---|---|---|
| FidelityHoldings | TableName | FidelityHoldings | FidelityHoldings | ✅ |
| FidelityHoldings | Keys | account_id (S, HASH) / snapshot_time (S, RANGE) | same | ✅ |
| FidelityHoldings | BillingMode | PAY_PER_REQUEST | PAY_PER_REQUEST | ✅ |
| FidelityHoldings | Point-in-time recovery | DISABLED | false | ✅ |
| FidelityHoldings | TTL | DISABLED | not set | ✅ |
| FidelityHoldings | Deletion protection | false | false | ✅ |
| FidelityHoldings | Encryption | AWS owned key (default) | not set (default) | ✅ |
| FidelityHoldings | Table class | STANDARD | not set (default STANDARD) | ✅ |
| FidelityHoldings | DeletionPolicy | — | Retain | ✅ |
| MarketTicks | TableName | MarketTicks | MarketTicks | ✅ |
| MarketTicks | Keys | symbol (S, HASH) / timestamp (S, RANGE) | same | ✅ |
| MarketTicks | BillingMode | PAY_PER_REQUEST | PAY_PER_REQUEST | ✅ |
| MarketTicks | Point-in-time recovery | DISABLED | false | ✅ |
| MarketTicks | TTL | DISABLED | not set | ✅ |
| MarketTicks | Deletion protection | false | false | ✅ |
| MarketTicks | Encryption / table class | defaults | defaults | ✅ |
| MarketTicks | DeletionPolicy | — | Retain | ✅ |

## FidelityIngestStack

| Resource | Property | Live | CDK | Match |
|---|---|---|---|---|
| PullFidelityPortfolio | FunctionName | PullFidelityPortfolio | PullFidelityPortfolio | ✅ |
| PullFidelityPortfolio | Runtime | python3.15 | python3.15 | ✅ |
| PullFidelityPortfolio | Architecture | arm64 | arm64 | ✅ |
| PullFidelityPortfolio | Memory | 128 MB | 128 | ✅ |
| PullFidelityPortfolio | Timeout | 30 s | 30 | ✅ |
| PullFidelityPortfolio | Ephemeral storage | 512 MB | 512 | ✅ |
| PullFidelityPortfolio | Handler | lambda_function.lambda_handler | lambda_function.lambda_handler | ✅ |
| PullFidelityPortfolio | Env var names | SNAPTRADE_SECRET_ID | SNAPTRADE_SECRET_ID | ✅ |
| PullFidelityPortfolio | Role | role/TradingPipelineRole | role/TradingPipelineRole (existing, not created) | ✅ |
| PullFidelityPortfolio | Log group | /aws/lambda/PullFidelityPortfolio | Ref to the same log group | ✅ |
| PullFidelityPortfolio | Tracing / log format | PassThrough / Text | not set (same defaults) | ✅ |
| Log group | Name | /aws/lambda/PullFidelityPortfolio | same | ✅ |
| Log group | Retention | none (never expires) | none (INFINITE) | ✅ |
| Log group | DeletionPolicy | — | Retain | ✅ |
| HourlyFidelitySnapshot | Expression | cron(0 * * * ? *) | cron(0 * * * ? *) | ✅ |
| HourlyFidelitySnapshot | Timezone | America/Los_Angeles | America/Los_Angeles | ✅ |
| HourlyFidelitySnapshot | Flexible window | OFF | OFF | ✅ |
| HourlyFidelitySnapshot | State | ENABLED | ENABLED | ✅ |
| HourlyFidelitySnapshot | Target | PullFidelityPortfolio ARN | GetAtt of the Lambda | ✅ |
| HourlyFidelitySnapshot | Retry policy | 0 retries, 86400 s max age | 0, 86400 | ✅ |
| HourlyFidelitySnapshot | Role | service-role/Amazon_EventBridge_Scheduler_LAMBDA_70c67dd07f | same (existing) | ✅ |

## FidelityNetworkStack

| Resource | Property | Live | CDK | Match |
|---|---|---|---|---|
| Default VPC | Lookup | vpc-15105c71 | `Vpc.fromLookup({ isDefault: true })` | ✅ |
| Flow log `fl-0effc84b997d0a75e` | Managed? | Hand-made | Not managed (`manageFlowLog` = false) | ✅ (intentional) |
| Placeholder | WaitConditionHandle | — | New (free, no effect) | n/a |

## Must fix before import (Phase 2)

1. **Add `RemovalPolicy.RETAIN` to the Lambda and the schedule.** CloudFormation import requires a `DeletionPolicy` on **every** resource being imported. The tables and log group have it; `PullFidelityPortfolio` and `HourlyFidelitySnapshot` don't yet. Without it, `cdk import` refuses to run.
2. **Deploy `FidelityNetworkStack` normally, not with import.** An import operation can't create new resources at the same time, and this stack only contains the new placeholder. Import only the Data and Ingest stacks.

## Known differences (acceptable)

| Item | Detail |
|---|---|
| `ActionAfterCompletion` (schedule) | Live value `NONE`. Not a CloudFormation property, so it isn't in the template. `NONE` is the default, so nothing changes |
| Lambda `Description` | Live is an empty string; CDK omits it. Same effect |
| Build image vs runtime | Bundled in `python:3.13-slim` (linux/arm64) because no Python 3.15 build image exists yet. The dependencies are pure Python apart from `cryptography`/`cffi`, which ship aarch64 wheels that work on 3.15. Confirm with a test run after the first deploy |
| Lambda code | The CDK asset (53 MB unzipped) will replace the live 16 MB zip on the **first deploy after import**, not during the import itself. This is the first code change CloudFormation makes, so run the Lambda once afterwards |
| Role ARNs | The two existing roles are written as literal ARNs at synth time. `cdk.out/` is gitignored |
| Network placeholder | `AWS::CloudFormation::WaitConditionHandle`, needed because CloudFormation rejects a stack with no resources. Remove it once the flow log is managed |

## Tests and synth

- `npx jest`: 28 passed, 0 failed
- `npx cdk synth --all`: FidelityNetworkStack, FidelityDataStack, FidelityIngestStack synthesized, with Docker bundling for linux/arm64
