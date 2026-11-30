# Portfolio Dashboard — End-to-End Documentation

**Stack:** `FidelityDashboardStack` · **Pipeline:** `FidelityPipeline` (CodePipeline) · **Last updated:** 2026-11-28

This document traces the full data lineage behind the QuickSight "Portfolio
Overview" analysis — from the external APIs that produce the raw data, through
DynamoDB, the daily S3 export, the Athena views, and into the QuickSight
datasets and visuals — plus the AWS services involved at each stage.

> **Diagram:** see `docs/dashboard-architecture.html` (open it in a browser)
> for a lane-by-lane visual of the same services shown in §6 below, source
> to visual.

## 1. Data lineage, source to visual

```
SnapTrade (Fidelity, read-only)          Alpaca (free IEX feed, 30 symbols)
        │                                          │
        ▼                                          ▼
Lambda PullFidelityPortfolio              ECS Fargate "market-stream"
(hourly, EventBridge Scheduler)           (stream_alpaca.py, continuous)
        │                                          │
        ▼                                          ▼
DynamoDB FidelityHoldings                 DynamoDB MarketTicksV2
(PK account_id, SK snapshot_time)         (PK symbol, SK ts_id, 90-day TTL)
        │                                          │
        │              ┌───────────────────────────┘
        │              ▼
        │     Lambda ValuePortfolio
        │     (every 15 min, market hours PT)
        │              │
        │              ▼
        │     DynamoDB PortfolioValuations
        │     (PK account_id, SK valued_at)
        │              │
        └──────┬───────┴──────────────────────┐
               ▼                               ▼
      Lambda ExportLake (daily 1:30 AM PT) ────┘
      one gzipped JSON Lines file per dataset per day:
        s3://<lake-bucket>/curated/holdings/dt=YYYY-MM-DD/
        s3://<lake-bucket>/curated/market_ticks/dt=YYYY-MM-DD/
        s3://<lake-bucket>/curated/portfolio_valuations/dt=YYYY-MM-DD/
               │
               ▼
      Glue Catalog database `fidelity_lake`
      tables: holdings, market_ticks, portfolio_valuations
      (partition projection on dt, no crawler needed)
               │
               ▼
      Athena views (docs/athena-views/*.sql), queried via workgroup `fidelity`:
        v_daily_account_value   ← holdings (latest snapshot per account per day)
        v_position_pnl          ← holdings (per position per day)
        v_daily_ticks           ← market_ticks (OHLCV per symbol per day)
        v_portfolio_value_intraday ← portfolio_valuations (every 15-min run)
               │
               ▼
      QuickSight datasets (SPICE import, CfnDataSet — FidelityDashboardStack)
        Daily Account Value  (fidelity-daily-account-value)
        Position PnL         (fidelity-position-pnl)
        Daily Ticks          (fidelity-daily-ticks)
        Portfolio Value Intraday (fidelity-portfolio-value-intraday)
      each adds one calculated field (§3) via CreateColumnsOperation
               │
               ▼
      QuickSight Analysis "Portfolio Overview" (CfnAnalysis — fidelity-portfolio-overview)
        Sheet 1 — Portfolio Overview: KPI band + value trend line
        Sheet 2 — Positions: positions table with Position Weight
        Sheet 3 — Market: close-price trend + daily-range/volume table
```

## 2. Dataset-to-view mapping (verified against the live source files)

| QuickSight dataset | Athena view (`docs/athena-views/*.sql`) | Reads from (Glue table) | Underlying DynamoDB table |
|---|---|---|---|
| Daily Account Value | `v_daily_account_value` | `holdings` | `FidelityHoldings` |
| Position PnL | `v_position_pnl` | `holdings` | `FidelityHoldings` |
| Daily Ticks | `v_daily_ticks` | `market_ticks` | `MarketTicksV2` |
| Portfolio Value Intraday | `v_portfolio_value_intraday` | `portfolio_valuations` | `PortfolioValuations` |

The Glue tables are **partitioned by `dt`** with partition projection (no
crawler), reading the gzipped JSON Lines files `ExportLake` writes daily at
1:30 AM PT. `ExportLake`'s own docstring (`src/export_lake/lambda_function.py`)
confirms the exact S3 key layout:
`curated/<dataset>/dt=YYYY-MM-DD/part-0000.json.gz`, one file per dataset per
day, overwritten on re-run — `holdings` and `portfolio_valuations` are
flattened to one row per position; account numbers are already masked
(`****1234`) in DynamoDB before they ever reach S3 or the lake.

## 3. Calculated fields (added in `FidelityDashboardStack`, not in the Athena views)

| Dataset | Field | Expression |
|---|---|---|
| Daily Account Value | `Return Pct` | `ifelse({cost} = 0, 0, {unrealized_pnl} / {cost})` |
| Position PnL | `Position Weight` | `{market_value} / sumOver({market_value}, [{dt}, {account_name}], PRE_AGG)` |
| Daily Ticks | `Daily Range Pct` | `ifelse({close} = 0, 0, ({high} - {low}) / {close})` |
| Portfolio Value Intraday | `Fallback Rate` | `ifelse({live_prices} + {fallback_prices} = 0, 0, {fallback_prices} / ({live_prices} + {fallback_prices}))` |

These are declared in CDK (`infra/lib/dashboard-stack.ts`, `DATASETS[].calculatedFields`)
as `CreateColumnsOperation` transforms on each dataset's `LogicalTable1` — they
exist only inside each QuickSight dataset, not in the Athena view SQL itself,
so they're visible to QuickSight visuals but not to any other Athena consumer.

## 4. Sheet-to-field mapping (what each visual actually reads)

| Sheet | Visual | Dataset | Fields used |
|---|---|---|---|
| Portfolio Overview | KPI: Total Value | Portfolio Value Intraday | `total_value` (SUM) |
| Portfolio Overview | KPI: Unrealized P&L | Daily Account Value | `unrealized_pnl` (SUM) |
| Portfolio Overview | KPI: Return % | Daily Account Value | `Return Pct` (AVERAGE) |
| Portfolio Overview | Line: Portfolio value over time | Portfolio Value Intraday | `valued_at` (category), `total_value` (SUM) |
| Positions | Table: Positions by account and symbol | Position PnL | `account_name`, `symbol` (group by); `units`, `market_value`, `unrealized_pnl` (SUM), `Position Weight` (AVERAGE) |
| Market | Line: Close price by symbol | Daily Ticks | `dt` (category), `close` (AVERAGE), `symbol` (color) |
| Market | Table: Daily range by symbol | Daily Ticks | `symbol` (group by); `Daily Range Pct` (AVERAGE), `volume` (SUM) |

**Note on date fields:** `dt` and `valued_at` are `STRING` columns in every
underlying view (not `DATETIME`), matching the Glue table schemas. Every
chart that plots them uses `categoricalDimensionField`, not
`dateDimensionField` — QuickSight's `dateDimensionField` requires a true
`DATETIME`-typed column and rejects a string with `COLUMN_TYPE_INCOMPATIBLE`
(confirmed live, 2026-11-28). The ISO-formatted strings still sort and plot
correctly as category axes; this dashboard does not use QuickSight's
date-specific drill-down or date-range filtering.

## 5. Access control path (why QuickSight can read any of this)

QuickSight's Lake Formation checks evaluate the **QuickSight user ARN**
(`arn:aws:quicksight:us-east-1:378269357301:user/default/exerciseuser`), not
the IAM service role that CloudTrail shows assuming the session — confirmed
live after this was the root cause of a long SPICE-ingestion failure
(2026-11-28). That one principal holds:

| Grant | Scope |
|---|---|
| `DESCRIBE` | database `fidelity_lake` |
| `DESCRIBE` | database `default` (QuickSight's Athena queries execute with this as the execution context, even when the SQL fully-qualifies `fidelity_lake.<table>`) |
| `SELECT`, `DESCRIBE` | base tables `holdings`, `market_ticks`, `portfolio_valuations` |
| `SELECT`, `DESCRIBE` | all 4 views (`v_daily_account_value`, `v_position_pnl`, `v_daily_ticks`, `v_portfolio_value_intraday`) |
| `DESCRIBE` | the Data Catalog itself — granted by hand, outside CDK (see `infra/lib/dashboard-stack.ts`'s comment on why) |

All 9 CDK-managed grants are `AWS::LakeFormation::PrincipalPermissions`
resources in `FidelityDashboardStack`, imported via `cdk import` (the
resource's identifier is the compound string pair `[PrincipalIdentifier,
ResourceIdentifier]` — see `infra/import/dashboard-grants-mapping.json`).

## 6. AWS services involved (full stack)

| Layer | AWS service | Resource(s) | CDK stack |
|---|---|---|---|
| Ingest (holdings) | Lambda, EventBridge Scheduler, Secrets Manager | `PullFidelityPortfolio`, `HourlyFidelitySnapshot` | `FidelityIngestStack` |
| Ingest (market data) | ECS Fargate, Secrets Manager | `market-stream` service, cluster `fidelity-stream` | `FidelityStreamStack` |
| Ingest (valuation) | Lambda, EventBridge Scheduler | `ValuePortfolio` | `FidelityIngestStack` |
| Storage (operational) | DynamoDB | `FidelityHoldings`, `MarketTicksV2`, `PortfolioValuations` | `FidelityDataStack` |
| Lake export | Lambda, EventBridge Scheduler | `ExportLake` | `FidelityLakeStack` |
| Lake storage | S3 | `fidelity-lake-<account>-us-east-1` (private, encrypted, versioned) | `FidelityLakeStack` |
| Catalog | AWS Glue | database `fidelity_lake`, tables `holdings`/`market_ticks`/`portfolio_valuations` | `FidelityLakeStack` |
| Query engine | Amazon Athena | workgroup `fidelity`, the 4 views | `FidelityLakeStack` (workgroup) / hand-managed SQL (views) |
| Access control | AWS Lake Formation | admins, database/table/catalog grants (IAM + QuickSight-user principals) | `FidelityLakeStack`, `FidelityDashboardStack` |
| BI datasets | Amazon QuickSight | 4 `CfnDataSet` (SPICE), 1 Athena `CfnDataSource` | `FidelityDashboardStack` |
| BI visuals | Amazon QuickSight | `CfnAnalysis` "Portfolio Overview" (3 sheets) | `FidelityDashboardStack` |
| CI/CD | AWS CodePipeline, CodeBuild | `FidelityPipeline`, `Prod` stage | `FidelityPipelineStack` |

## 7. Known limitations / not yet built

- **No `CfnDashboard`** has been published yet — the analysis exists and is
  viewable/editable directly in QuickSight, but isn't yet a separately
  shareable, read-only "dashboard" object.
- **No date-range filter** across sheets — deliberately deferred.
- **The catalog-level Lake Formation grant** for the QuickSight user ARN is
  hand-managed in AWS, not CDK, due to an unresolved bug in this CDK version's
  local template validator for `CfnPrincipalPermissions.ResourceProperty.catalog`
  (every object-shaped value is rejected locally; `null` passes locally but
  is rejected by the live CloudFormation API).
- **A recurring, never-root-caused quirk**: several `FidelityDashboardStack`
  deploys this session hit a transient `Internal Failure`/`AlreadyExists`
  mid-changeset that triggered a stack-level rollback, while the individual
  resource still landed `UPDATE_COMPLETE`/`CREATE_COMPLETE`. Resolved each
  time by re-deploying; the mechanism itself is not understood.

See `PLAN.md`'s 2026-11-28 entries for the full build history, including
every live-only error encountered and its fix.
