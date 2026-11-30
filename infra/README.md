# infra: CDK app for fidelity-pipeline

AWS CDK (TypeScript) for every stack in the pipeline. Deployed by CodePipeline (`FidelityPipeline`) from `main`; see the root [README](../README.md) for the architecture and [PLAN_KAFKA_EKS.md](../PLAN_KAFKA_EKS.md) for the Kafka + EKS extension.

## Layout

| Path | What |
|---|---|
| `bin/fidelity-pipeline.ts` | App entry point; creates `FidelityPipelineStack` |
| `lib/pipeline-stack.ts` | CodePipeline: source, tests + synth, self-update, assets, `Prod` stage, Data-stack approval, smoke test, alerts |
| `lib/stage.ts` | The `Prod` stage: which stacks deploy, in what order, and the `mskBootstrapServers` switch for Phase 2 |
| `lib/network-stack.ts`, `data-stack.ts`, `ingest-stack.ts`, `stream-stack.ts`, `lake-stack.ts`, `dashboard-stack.ts` | Core pipeline |
| `lib/kafka-stack.ts`, `eks-stack.ts` | Kafka + EKS extension. **Bill by the hour** |
| `lib/stream-storage-stack.ts`, `stream-iceberg-stack.ts` | Stream bucket, `LatestPrices`, `TicksDeadLetter`, Iceberg table and merge Lambda. Retained; nothing hourly |
| `test/` | Jest tests, one file per area (`fidelity-pipeline`, `kafka-stack`, `stream-kafka`, `stream-storage-stack`, `stream-iceberg-stack`) |
| `import/` | Resource mappings used for past `cdk import` runs |

## Context settings (`cdk.json`)

| Key | Meaning |
|---|---|
| `mskBootstrapServers` | IAM bootstrap brokers of `fidelity-ticks`. Set = the live stream also publishes to Kafka (Phase 2). Empty = off, and the stream stack has no reference to the Kafka stack. Empty it and merge **before** deleting the Kafka stack |
| `manageFlowLog` | `true` makes `FidelityNetworkStack` manage the VPC flow log (off) |

`cdk.context.json` is git-ignored; synth looks up the default VPC through the CDK lookup role.

## Commands

Run from `infra/`:

```bash
npm run build && npx jest                                     # type-check and run all tests
npx cdk ls                                                    # list stacks
npx cdk synth 'FidelityPipelineStack/Prod/<StackName>'        # one stack's template
npx cdk diff 'FidelityPipelineStack/Prod/*' --no-color        # what a merge would change
```

Stacks live inside the pipeline, so selectors need the full `FidelityPipelineStack/Prod/…` path. **Don't `cdk deploy` the app stacks by hand**: merge to `main` and let the pipeline deploy, or CloudFormation and git drift apart.

## Deleting a stack

CDK Pipelines never deletes a stack you remove from `stage.ts`. To remove one: take it out of `stage.ts` and merge, then `aws cloudformation delete-stack --stack-name <name>`. For Kafka + EKS, follow the teardown order in the root README.
