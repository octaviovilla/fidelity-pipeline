# Kafka + EKS Extension Plan

> **Project:** fidelity-pipeline · **Region:** `us-east-1` · **Drafted:** November 29, 2026
> **Decisions:** Amazon MSK Serverless for Kafka · Amazon EKS with a **managed node group** for the consumer (§6, confirmed 2026-11-29) · **single-sitting demo** — both stacks are deployed, demoed and torn down on the same day, because together they cost ~$0.88/hour while running (§9, revised 2026-11-29); the original Fargate→DynamoDB streaming pipeline keeps running as the long-term/default path · **`kubectl apply -k` (kustomize)** for deploying the consumer manifests, no Helm (confirmed 2026-11-29, closes Q2) · same CDK/TypeScript + CodePipeline conventions as the rest of the repo
> **Status (2026-11-29, evening):** Phase 1, 1b and 3 code written: Kafka stack, EKS stack, consumer, Kubernetes manifests, replay harness. Kafka stack synth passes and its 13 Jest tests pass; consumer validation's 31 pytest tests pass. Nothing is deployed; nothing in AWS has changed. See §13 for the build log.

---

## 1. Why this extension

`fidelity-pipeline` already demonstrates, end to end and *deployed*: Python Lambdas, SQL (Athena views), Docker (the `market_stream` container), CI/CD (CodePipeline), and least-privilege IAM/S3 (see [README.md](README.md), [PLAN.md](PLAN.md)). Two pieces are missing from that story: a message broker with partitions/consumer-groups/lag semantics, and a Kubernetes workload with real resource requests/limits and autoscaling. Today those roles are played by DynamoDB (no broker) and Fargate (no Kubernetes).

This plan adds both by inserting a Kafka hop between the existing Alpaca producer and storage, and moving the *consumer* side onto EKS. It intentionally keeps every existing stack (`FidelityDataStack`, `FidelityIngestStack`, `FidelityStreamStack`, `FidelityLakeStack`, `FidelityDashboardStack`, `FidelityPipelineStack`) unchanged and additive — this is new stacks and a modified producer, not a rewrite.

**What this buys the portfolio story, concretely:**

| Gap in the original ask | How this plan closes it |
|---|---|
| Kafka: partitions, consumer groups, lag | New topic `market-ticks`, partitioned by symbol hash; 2+ pod consumer group; lag watched via CloudWatch (MSK) and exposed to the HPA |
| Kubernetes on EKS: CPU requests/limits, scaling | New EKS cluster running the consumer Deployment, explicit `resources.requests/limits`, HPA on CPU and/or consumer lag |
| Python: validation, missing values, schema handling | The consumer is new code, not a relabeled Lambda — it is where the Alpaca payload is actually validated and normalized before it lands anywhere |
| SQL, Docker, CI/CD, IAM/S3 | Already proven elsewhere in the repo; this plan reuses the same patterns rather than inventing new ones |

## 2. Guiding principles (same as PLAN.md §2)

- **Additive, not a rewrite.** Existing stacks keep working unmodified during the build; the old Fargate-to-DynamoDB path stays live until the new path is verified, then is retired deliberately (mirrors the EC2→Fargate handoff already done once in this repo).
- **`RemovalPolicy.RETAIN`** stays on the repo's existing stateful resources. Nothing this extension adds is retained: the MSK cluster is deliberately left on the default delete policy, because it's demo-window infrastructure meant to be torn down (Phase 6). Topic data is lost on teardown, which is fine, since the S3 lake holds the source data.
- **No secrets in git or CloudFormation.** The consumer reads the same `fidelity-pipeline/alpaca`-adjacent pattern: cluster bootstrap brokers are not secret, but anything credential-like goes through Secrets Manager + IRSA, never a Kubernetes Secret checked into git.
- **Small stacks.** Kafka infra, EKS cluster, and the consumer workload are separable so a change to one can't blast-radius the others.
- **Cost-aware by default.** Every component defaults to the cheapest viable shape (see §9) with an explicit, documented upgrade path if demo needs change.

## 3. Current state (what this plan changes)

| Resource | Today | After this plan |
|---|---|---|
| Producer | `stream_alpaca.py` on Fargate, writes directly to DynamoDB `MarketTicksV2` (see [src/market_stream/README.md](src/market_stream/README.md)) | Same container, **same Fargate service**, but also (or instead of) publishing each trade to a new Kafka topic `market-ticks` |
| Consumer | None — DynamoDB is written directly | New Python consumer, containerized, running as a Kubernetes Deployment on EKS, in consumer group `ticks-processor` |
| Validation/transform | Minimal, inline in the producer | Moved into the consumer: schema checks, missing-field handling, normalization, before writing to DynamoDB/S3 |
| Broker | None | Amazon MSK Serverless, topic `market-ticks`, partitioned by symbol |
| Orchestration | ECS Fargate only | ECS Fargate (producer, unchanged) **+** EKS (new, consumer only) |
| IAM | `MarketStreamRole` (task role, DynamoDB + Secrets Manager) | Unchanged, **plus** a new producer policy for `kafka-cluster:*` write actions, **plus** a new EKS pod IAM role (IRSA) for the consumer |

## 4. Target repository layout (additions only)

```
fidelity-pipeline/
├── PLAN_KAFKA_EKS.md              ← this file
├── src/
│   ├── market_stream/             ← existing producer; add a Kafka publish path
│   │   └── stream_alpaca.py       ← modified: publish to Kafka in addition to / instead of DynamoDB
│   └── ticks_consumer/            ← new
│       ├── consumer.py            ← kafka-python consumer, validation, writes to DynamoDB + S3
│       ├── validation.py          ← schema/missing-value handling (the "Python" deliverable)
│       ├── requirements.txt
│       ├── Dockerfile             ← python:3.11-slim, non-root, arm64
│       └── tests/
│           └── test_validation.py ← pytest: missing fields, schema drift, bad types
├── k8s/                           ← new: plain manifests (kept alongside CDK, not inside it)
│   ├── namespace.yaml
│   ├── deployment.yaml            ← resources.requests/limits, readiness/liveness probes
│   ├── hpa.yaml                   ← HorizontalPodAutoscaler
│   ├── serviceaccount.yaml        ← IRSA-annotated ServiceAccount
│   ├── jobs/                      ← one-off Jobs that must run inside the VPC
│   │   ├── create-topic.yaml      ← creates market-ticks (Phase 1, run once Phase 3 is up)
│   │   └── replay.yaml            ← runs scripts/replay_market_ticks.py (Phase 1b)
│   └── kustomization.yaml
└── infra/lib/
    ├── kafka-stack.ts             ← new: MSK Serverless cluster, topic config, security group
    └── eks-stack.ts               ← new: EKS cluster, node group or Fargate profile, IRSA roles
```

## 5. Stack design (extends PLAN.md §5)

| Stack | Contains | Depends on |
|---|---|---|
| `FidelityKafkaStack` | MSK Serverless cluster `fidelity-ticks` (IAM auth, 3 subnets), shared client security group `fidelity-kafka-clients`, reusable producer/consumer IAM policy statements. **Not** the topic: that's a Kubernetes Job (Phase 1 step 3) | Default VPC (looked up directly, like the other stacks) |
| `FidelityEksStack` | EKS cluster `fidelity-eks` (L1 constructs), managed node group (1–2 × `t4g.small`), add-ons incl. `metrics-server` and `eks-pod-identity-agent`, access entry for `exerciseuser`, the 9098 rule from the EKS cluster security group into Kafka's, three pod roles via **EKS Pod Identity** (not IRSA), and two ECR repositories | `FidelityKafkaStack` (passed in as a prop); default VPC |
| `FidelityStreamStack` (existing, modified) | Add an IAM statement for Kafka IAM-auth connect/publish to `MarketStreamRole`; no new resources | unchanged otherwise |

The Kubernetes workload itself (`k8s/*.yaml`) is **not** CDK — it's applied with `kubectl`/`kustomize` from the pipeline (see §8). This mirrors how real teams split "cluster infrastructure" (IaC) from "what runs on the cluster" (K8s manifests / Helm).

## 6. EKS compute model (decided)

| Option | Pros | Cons | Cost (~, us-east-1) |
|---|---|---|---|
| **EKS Fargate profile** (no EC2 nodes to manage) | Simplest IAM/networking story, no node patching, fits a demo-scale workload | Can't demonstrate node-level CPU bin-packing across pods; HPA still works but "CPU requests/limits" land on a per-pod Fargate vCPU/memory combination rather than a shared node | Pod vCPU/GB-hour billing, roughly $15–25/mo for 1–2 small pods running continuously |
| **Managed node group, 1× `t3.small` or `t4g.small`, min 1 / max 2** | Closer to a "real" K8s cluster — requests/limits actually compete for node capacity, HPA scaling is more visible/demoable | You own node patching/AMI updates; slightly more to explain | Node EC2 cost (~$15/mo for a t4g.small) + EKS control plane ($73/mo flat) |
| **Both** (Fargate profile for system pods, node group for the consumer) | Most realistic | Most moving parts | Sum of both |

**EKS control plane is a flat ~$73/month regardless of compute model.** (Revised: it's not the dominant cost after all. MSK Serverless's hourly cluster fee is about 7× larger, see §9.) Given the stated goal is a portfolio piece demonstrating "CPU requests, limits, and scaling," I'd recommend the **managed node group** option: it's the one where requests/limits and HPA scaling are genuinely visible in `kubectl top nodes` / `describe hpa`, which matters more for an interview walkthrough than cost savings. Flagging this as **Open Question Q1** for your confirmation before Phase 3.

> **Decided 2026-11-29:** managed node group, as recommended above.

## 7. Phases

### Phase 1 — Kafka infrastructure, no workload changes

**Status (2026-11-29):** code written in `infra/lib/kafka-stack.ts` and added to `infra/lib/stage.ts`. `cdk synth 'FidelityPipelineStack/Prod/FidelityKafkaStack'` passes. Not deployed; kept on a branch.

1. `FidelityKafkaStack`: MSK Serverless cluster `fidelity-ticks`, IAM auth only, shared client security group `fidelity-kafka-clients`, and reusable producer/consumer IAM policy statements (attached to roles in Phases 2 and 3).
2. **Subnets:** 3 of the default VPC's 6, one each in `us-east-1a`, `1b` and `1c` (`KAFKA_AVAILABILITY_ZONES`). In this account those are zone IDs `use1-az6`, `use1-az1` and `use1-az2`. This skips `use1-az3` (`us-east-1e`), which I believe MSK Serverless doesn't support; AWS's docs don't list supported zones, so that's unconfirmed. If a deploy fails on a zone, swap in `us-east-1d` or `us-east-1f`. Put the Phase 2 producer and the Phase 3 EKS nodes in the same 3 zones.
3. **Topic `market-ticks`** (6 partitions, key = `symbol`) is not created by CDK. `CfnTopic` exists at this CDK version, but its Serverless support isn't confirmed. MSK Serverless has no public endpoint, so the topic can't be created from a laptop either. It's created by a one-off Kubernetes Job on the EKS cluster (`k8s/jobs/create-topic.yaml`) once Phase 3 is up.
4. **Merge timing:** merging to `main` makes CodePipeline create the cluster, and MSK Serverless bills by the hour even with no topic. Merge Phase 1 just before Phase 3 is ready, not earlier.
5. Jest tests asserting the cluster config (IAM auth on, cluster name, 3 subnets). Still to write.
6. **Done when:** the cluster is `ACTIVE`, the create-topic Job has run, and listing topics from inside the VPC shows `market-ticks`.

### Phase 1b — Replay harness (demo/ops utility, not a CDK resource)

Alpaca's free IEX feed only has data during market hours (~6:30 AM–1:00 PM PT, weekdays), which makes Kafka concepts hard to demo on demand. Rather than wait for the market to be open every time partitions/consumer-groups/lag need to be shown, this phase adds a small **replay script** that plays back already-captured historical ticks onto the real `market-ticks` topic, so Phase 4's demo work is not time-of-day-dependent.

**Source data:** the S3 lake already has this. `curated/market_ticks/dt=YYYY-MM-DD/` holds one gzipped JSON-Lines file per UTC day (see [README.md](README.md) §"Data lake"), going back to the 2026-11-14/11-21 backfill. Last week's trading days (Mon 2026-11-23 → Fri 2026-11-27) are already sitting there — no new export or DynamoDB scan needed.

**`scripts/replay_market_ticks.py`** (new, one-off/demo utility — same category as the already-deleted `backfill_marketticks_v2.py` and `repair_account_labels.py`, i.e. not part of any CDK stack or the always-on pipeline):

1. Accepts a date range (default: last week's 5 trading days) and reads the matching `curated/market_ticks/dt=.../*.json.gz` objects from the lake bucket.
2. Sorts rows by their original `ts_id` (`<timestamp>#<trade id>`) so replay preserves original ordering within and across symbols.
3. Publishes each row to the real `market-ticks` topic using the same IAM-auth publish path the producer uses (reuse the auth helper added in Phase 2, don't duplicate it).
4. Paces the replay with a `--speed` multiplier against the original inter-trade gaps (default `10x`; `0` = as fast as possible) so a demo doesn't take the original 6.5 market hours.
5. Tags replayed records (`"replay": true` field, or a dedicated `source` field) so they're visibly distinguishable from live trades in logs, the optional S3 comparison copy (Phase 3 step 2), and the dead-letter path — never silently mixed with live data.
6. Prints a summary (`N rows replayed across M symbols, <elapsed>s`), and logs progress every N rows so a long replay isn't silent.

**What this does and doesn't change:**
- Does **not** touch the producer, the consumer, or any live DynamoDB/S3 path — it only publishes to Kafka, exactly like `stream_alpaca.py` does, so the rest of the pipeline (consumer validation, DynamoDB write, DLQ) is exercised unmodified.
- Does **not** require EKS or the consumer to exist yet to be *written* — but it does need Phase 1 (topic) and the producer's IAM-auth publish helper from Phase 2 to be *runnable*. In practice this means writing it alongside Phase 2 and first running it once Phase 3's consumer is up.
- Is **not scheduled or CDK-managed** — started on demand when a demo is needed, as a Kubernetes Job (see below).

**Done when:** running the script against last week's lake data produces visible partition distribution and consumer-group activity in Phase 4's verification steps, without the market being open.

**Status and where it runs (updated 2026-11-29):**
- Code written: `scripts/replay_market_ticks.py` and the shared `src/market_stream/kafka_publisher.py`, which reports delivery failures and aborts the replay after 5 in a row. The publisher was pulled forward from Phase 2.
- `--dry-run` works anywhere, since it only reads S3. Run on 2026-11-29 for 2026-11-23 to 11-27: 1,054,896 rows, 29 of 30 symbols, 0.2 s. The missing symbol is `NSRGY`, an OTC ADR with no IEX trades in that window. That's expected, not a lake gap.
- Publishing for real can't run from a laptop, because MSK Serverless is only reachable inside the VPC. It runs as a Kubernetes Job on the EKS cluster (`k8s/jobs/replay.yaml`). That Job needs an image containing the script and the publisher, and an IRSA role with `s3:GetObject` on `curated/market_ticks/` plus the producer Kafka permissions.

### Phase 2 — Producer: dual-write to Kafka

1. Add a Kafka publish call to `stream_alpaca.py`'s `handle_trade`/flush path, using `aws-msk-iam-sasl-signer-python` for IAM auth (no static credentials).
2. **Dual-write, don't cut over yet**: keep the existing DynamoDB write path live. This mirrors the EC2→Fargate handoff pattern already used once in this repo (run both, compare, then cut over) — see [README.md](README.md) changelog, 2026-11-24.
3. Add `MarketStreamRole` the IAM actions `kafka-cluster:Connect`, `kafka-cluster:WriteData`, `kafka-cluster:DescribeTopic` scoped to the one cluster/topic ARN.
4. **Done when:** CloudWatch MSK metrics show `BytesInPerSec > 0` on the topic during market hours, and DynamoDB writes are unaffected (no regression in existing `market-stream-no-trades-flushed` alarm).

> **Note:** factor the IAM-auth Kafka publish call in `stream_alpaca.py` into a small shared helper (e.g. `src/market_stream/kafka_publisher.py`) rather than inlining it, so Phase 1b's replay script and the consumer's tests can reuse/mirror it instead of re-deriving the SASL/IAM signer setup from scratch.

### Phase 3 — EKS cluster and consumer

1. `FidelityEksStack`: EKS control plane, OIDC provider for IRSA, the compute model chosen in §6 (Q1).
2. `src/ticks_consumer/`: a `kafka-python` (or `confluent-kafka`) consumer in group `ticks-processor`, reading `market-ticks`:
   - **Validation (`validation.py`, the Python deliverable):** handles missing fields (e.g. a trade missing `conditions` or `exchange`), type coercion (string vs numeric price), and schema drift (Alpaca adding/renaming a field — fail soft: log + dead-letter the record, don't crash the pod).
   - On success: writes to `MarketTicksV2` (same table, so Athena/QuickSight downstream is unaffected) and optionally a raw copy to S3 `curated/market_ticks_v2_via_kafka/` for comparison during cutover.
   - Malformed records go to a `market-ticks-dlq` topic (or a DynamoDB "dead letter" table — simpler, avoids a second MSK topic's worth of config) rather than being dropped silently.
3. `Dockerfile`: same `python:3.11-slim` base as `market_stream`, arm64, non-root.
4. `k8s/deployment.yaml`: 2 replicas, explicit:
   ```yaml
   resources:
     requests: { cpu: "100m", memory: "128Mi" }
     limits:   { cpu: "250m", memory: "256Mi" }
   ```
   plus liveness/readiness probes (e.g. a small HTTP health endpoint reporting last-successful-poll time, so a stuck consumer gets restarted — the K8s analogue of the existing `market-stream-no-trades-flushed` alarm).
5. `k8s/hpa.yaml`: `HorizontalPodAutoscaler` targeting the Deployment, `minReplicas: 1`, `maxReplicas: 4`, `averageUtilization: 70` on CPU to start. Document the extension to lag-based scaling (KEDA + MSK lag metric) as an explicit **optional stretch goal**, not required for the core deliverable — true consumer-lag-based HPA needs KEDA or a custom metrics adapter, which is a meaningful extra chunk of infra for a demo.
6. **Pod Identity (replaces IRSA, decided 2026-11-29):** one service account and one IAM role per workload, mapped by `CfnPodIdentityAssociation` in `eks-stack.ts`. No OIDC provider or service-account annotations. `ticks-consumer` → read `market-ticks` as `ticks-processor`, write `MarketTicksV2`; `ticks-replay` → read `curated/market_ticks/` in the lake, write `market-ticks`; `kafka-admin` → create the topic only.
7. **Done when:** `kubectl get pods -n fidelity` shows 1–2 Running pods, `kubectl describe hpa` shows live CPU metrics, and `MarketTicksV2` receives rows via the Kafka path with the same shape as the direct-write path.
8. **One-off Jobs:** `k8s/jobs/create-topic.yaml` (run first, before the consumer starts) and `k8s/jobs/replay.yaml` (see Phases 1 and 1b). They run on this cluster because inside the VPC is the only place MSK Serverless can be reached.

> **Out of scope (decided 2026-11-29):** no windowed stream aggregation (e.g. computing OHLC bars per minute inside the consumer) and therefore no watermark/event-time-lateness handling anywhere in this extension. The consumer validates and writes each tick independently — there's no "close this window" decision to make. Ordering is handled at the Kafka level instead: partitioning by `symbol` in `kafka_publisher.py` guarantees per-symbol in-order delivery, and the replay script sorts by `ts_id` before publishing. Time-bucketed aggregation already exists as batch SQL in the Athena views (`v_daily_ticks`, etc.), which don't need watermarks either. If a future phase added real windowed streaming aggregation, that component would need its own lateness policy — not anticipated here.

### Phase 4 — Prove partitions, consumer groups, and lag

This phase has no new infrastructure — it's the verification/demo step that makes the Kafka concepts visible and explainable, which matters for a portfolio piece:

1. Scale the consumer Deployment to 2–3 replicas and confirm (via `kafka-consumer-groups.sh --describe --group ticks-processor`) that partitions are distributed across members, not all on one pod.
2. Deliberately pause one consumer pod (`kubectl scale --replicas=0` briefly, or a manual `SIGSTOP`) during market hours, confirm lag rises on its assigned partitions (`kafka-consumer-groups.sh ... --describe` shows `LAG` per partition), then resume and confirm lag drains.
3. Capture this lag behavior as a CloudWatch metric (MSK exposes per-topic/partition consumer lag metrics natively when using IAM auth + the Kafka Admin API, or scrape via a small exporter) and wire it as the input for the stretch-goal lag-based HPA from Phase 3 step 5, if pursued.
4. Document the before/after lag numbers and partition-assignment output in the repo — this is the evidence an interviewer would ask to see.

### Phase 5 — CI/CD integration

1. Extend `FidelityPipelineStack`'s synth stage: `pytest` for `ticks_consumer/tests/`.
2. Add a build step that builds and pushes the consumer image (same ECR pattern as the existing `market_stream` image build — see [README.md](README.md) "Making a change").
3. Add a deploy step: `kubectl apply -k k8s/` (or switch to Helm if you'd rather template values — flagged as **Open Question Q2**) against the EKS cluster, authenticated via the pipeline's CodeBuild role mapped into the cluster's `aws-auth` ConfigMap / EKS access entries.
4. Gate the K8s deploy behind the same manual-approval pattern already used for `FidelityDataStack` changes, since a bad consumer rollout could affect a live table.
5. **Done when:** a push to `main` that changes `src/ticks_consumer/` or `k8s/` rebuilds the image and rolls out a new consumer revision automatically, with the existing CodePipeline email alerts on failure.

### Phase 6 — Cutover and retirement (optional, mirrors the EC2→Fargate pattern)

**Decided 2026-11-29: this extension is a demo build, not a permanent cutover.** The original Fargate→DynamoDB streaming pipeline (producer writing directly to `MarketTicksV2`, as it does today) stays the long-term, always-on path. Kafka + EKS are deployed, demoed (Phases 1–4) and **torn down the same day** (revised from "this week" once MSK Serverless's hourly cluster charge was found, §9). This phase is the teardown procedure, not an optional cutover. If something breaks mid-demo, tear down and come back another day rather than leaving the clusters running overnight.

1. **Do not** stop the producer's direct-to-DynamoDB write path — it was never paused during the build (Phase 2 is dual-write, additive only) and remains the pipeline's only path going forward.
2. Capture evidence before tearing anything down: the Phase 4 partition-distribution and lag drain/rise output, `kubectl describe hpa` scaling events, and a screenshot or log excerpt of the consumer group in action. This is what the portfolio artifact actually needs — the running cluster itself is not the deliverable, the *evidence that it worked* is.
3. **Tear down EKS first, then Kafka.** These stacks are deployed by CodePipeline, so `cdk destroy` from a laptop isn't the path, and the pipeline would recreate anything still listed in `stage.ts`. For each stack: remove it from `infra/lib/stage.ts` and merge to `main`, so the pipeline stops managing it. Then delete it with `aws cloudformation delete-stack --stack-name FidelityEksStack` (then `FidelityKafkaStack`), and wait with `aws cloudformation wait stack-delete-complete --stack-name <name>`. Removing a stack from `stage.ts` alone does **not** delete it: the cluster keeps running and billing. Confirm both are gone with `aws eks list-clusters` and `aws kafka list-clusters-v2`.
4. Leave `src/ticks_consumer/`, `k8s/`, and the two new CDK stack files **in the repo** (not deleted) — they're the portfolio evidence of the build. To redeploy for an interview walkthrough, add the two stacks back to `stage.ts`, merge, then rerun the create-topic Job.
5. Update `README.md` to note the Kafka+EKS path as a **demonstrated, on-demand extension** (how to redeploy it, what it proves) rather than describing it as the production path — the production architecture diagram stays as-is, describing the Fargate→DynamoDB pipeline that keeps running.
6. Skip Phase 5's manual-approval gate for Kubernetes deploys unless the cluster stays up longer. It isn't worth wiring for infrastructure that's torn down after a week.

## 8. CI/CD pipeline shape (extends PLAN.md §9)

> **Scope note (2026-11-29):** since this is a single-sitting demo (§7 Phase 6), full CI/CD integration (this section, and Phase 5) is out of scope. Phases 1–4 are the priority: get Kafka + EKS running, replay last week's data, prove partitions/consumer-groups/lag, capture the evidence, then tear down.

**Deploy tooling (decided 2026-11-29): plain `kubectl apply -k k8s/` via kustomize, no Helm** — simplest option, nothing extra to learn/debug for a one-week, tear-down-after build.

```
Source (main) ──▶ Synth/Test (CodeBuild) ──▶ UpdatePipeline ──▶ Assets ──▶ Deploy "Prod" stage
                    │                                                        │
                    ├─ existing: npm test, pytest (Lambdas)                  ├─ existing stacks, unchanged
                    ├─ new: pytest src/ticks_consumer/tests/                 ├─ FidelityKafkaStack, FidelityEksStack (new)
                    ├─ new: docker build ticks_consumer → ECR                ├─ ManualApprovalStep before EKS/Kafka changes
                    └─ npx cdk synth (now includes kafka-stack, eks-stack)   └─ kubectl apply -k k8s/ (new CodeBuild step,
                                                                                 cluster auth via EKS access entries)   ← kustomize, no Helm chart
```

## 9. Cost (rough, us-east-1, revised 2026-11-29)

**Correction:** the first draft of this section said MSK Serverless had no cluster fee and would cost a few dollars a month. That was wrong. It charges an hourly fee per cluster whether or not any data flows, and that fee is the largest cost here. The MSK figure below comes from a third-party pricing guide, not AWS's pricing page; **check https://aws.amazon.com/msk/pricing/ before merging.**

| Item | Per hour | Per day | Per week | Per month |
|---|---|---|---|---|
| MSK Serverless cluster (~$0.75/cluster-hour) | $0.75 | $18.00 | $126 | ~$540 |
| MSK partitions (6 × ~$0.0015/partition-hour) | $0.01 | $0.22 | $1.50 | ~$6.50 |
| EKS control plane | $0.10 | $2.40 | $16.80 | ~$73 |
| 1 × t4g.small node | ~$0.02 | ~$0.40 | ~$2.80 | ~$12 |
| **Total, while running** | **~$0.88** | **~$21** | **~$148** | **~$630** |

Plus small usage charges: MSK data in/out per GB (the ~1M-row replay is well under 1 GB), ECR image storage, and DynamoDB writes from the consumer.

**What a single-sitting demo costs:** merge → CodePipeline deploy → `scripts/demo_deploy.sh replay` → ~35–45 min for the replay to drain → capture evidence → teardown is roughly 3–4 hours of runtime, so **about $3–4**. The clusters are billed from the moment CodePipeline creates them until `delete-stack` finishes, so start the teardown as soon as the evidence is saved.

**Biggest risk:** forgetting to tear down. A missed teardown costs ~$21/day. Confirm both clusters are gone at the end of the sitting (`aws eks list-clusters`, `aws kafka list-clusters-v2`). For a safety net, an AWS Budgets alert at ~$10 for the month emails you if they're left running.

This is far more expensive per hour than the rest of the repo, which is almost entirely serverless and pay-per-request. That's the reason for the same-day teardown (Q4).

## 10. Risks and mitigations

| Risk | Mitigation |
|---|---|
| MSK IAM auth + Python client setup is fiddly (SASL/IAM signer library version drift) | Prototype the producer's Kafka publish call locally against the real MSK Serverless endpoint before wiring it into the CDK pipeline; don't debug IAM auth for the first time inside CodeBuild |
| Clusters left running after the demo (~$21/day, mostly MSK's hourly cluster fee) | Same-day teardown (Phase 6 step 3); confirm with `aws eks list-clusters` and `aws kafka list-clusters-v2`; an AWS Budgets alert as a backstop |
| Dual-write period (Phase 2) causes confusion about which path is authoritative | Keep it time-boxed and documented; Phase 6 §3 explicitly decides the end state |
| IRSA / `aws-auth` misconfiguration locks CodeBuild out of `kubectl apply` | Add the CodeBuild role to EKS access entries in the same stack/PR that creates the cluster, mirroring the Lake Formation admin lesson already learned in this repo (add the deploy role as admin *before* any grants depend on it) |
| Consumer crashes on an unexpected Alpaca schema change | This is precisely what Phase 3 step 2's validation layer and dead-letter path are for — treat a DLQ record, not a pod crash, as the correct failure mode |
| MSK Serverless is only reachable inside the VPC, so topic creation and replay can't run from a laptop | Run both as one-off Kubernetes Jobs on the EKS cluster (Phase 3 step 8), and merge Phase 1 just before Phase 3 so the cluster doesn't sit idle and billing |

## 11. Open questions (answer before or during Phase 3)

1. ~~**EKS compute model (§6):** managed node group (recommended) vs. Fargate profile vs. both?~~ **Decided: managed node group.**
2. ~~**Deploy tooling (§8):** plain `kubectl apply -k` (kustomize) or Helm chart?~~ **Decided: kustomize, no Helm.**
3. ~~**End state after cutover (§7 Phase 6):** keep Kafka+DynamoDB dual-write permanently as a demo-compare feature, or fully retire the direct-write path?~~ **Decided: neither — no cutover at all. The direct-write path stays the only live path; Kafka+EKS never becomes primary.**
4. ~~**Always-on vs. demo-window (§9):** leave the clusters running or stand them up only for the demo?~~ **Decided: demo only, revised 2026-11-29 to a single sitting with same-day teardown, since running both costs ~$21/day (§9).**

## 12. Milestones

| # | Milestone | Rough effort |
|---|---|---|
| M1 | Phase 1: MSK Serverless cluster + topic | 1 session |
| M2 | Phase 2: producer dual-write, verified in CloudWatch | 1 session |
| M3 | Phase 3: EKS cluster + consumer with requests/limits + HPA | 2–3 sessions |
| M4 | Phase 4: partition/lag demonstration captured and documented | 1 session |
| M5 | Phase 5: CI/CD wired end to end | 1–2 sessions |
| M6 | Phase 6 (optional): cutover | 1 session |
| M6b | **Teardown, same day as the demo** — once Phase 4 evidence is captured, remove both stacks from `stage.ts`, merge, then `aws cloudformation delete-stack` (EKS first) | <1 hour |
| M1b | Phase 1b: replay harness (`scripts/replay_market_ticks.py`), written alongside M2, first run once M3 lands | <1 session |

> **Recommended order (updated 2026-11-29):** all code (done) → one sitting: merge → `scripts/demo_deploy.sh replay` (consumer, create-topic Job, lag check, replay) → 4 (capture evidence) → **teardown (M6b)** the same day. Phase 2 (live producer to Kafka) and Phase 5 (CI/CD) are optional and not needed for the demo. Phase 4 is where the Kafka-specific concepts (partitions, consumer groups, lag) become concretely demonstrable — that evidence, not the live cluster, is what outlives the sitting.

## 13. Build log (2026-11-29)

**Written and checked:**

| Piece | Files | Checked |
|---|---|---|
| Kafka stack | `infra/lib/kafka-stack.ts`, `infra/test/kafka-stack.test.ts` | synth passes; 13 Jest tests pass |
| EKS stack | `infra/lib/eks-stack.ts` | built locally; synth to re-run after the ECR repositories were added |
| Consumer | `src/ticks_consumer/` (`validation.py`, `consumer.py`, `create_topic.py`, `msk_auth.py`, `Dockerfile`, tests) | 31 pytest tests pass; `consumer.py` untested until the cluster exists |
| Manifests | `k8s/` (namespace, service accounts, Deployment, HPA) and `k8s/jobs/{create-topic,replay}/` | all parse; service account names match `eks-stack.ts` |
| Replay | `scripts/replay_market_ticks.py`, `scripts/replay.Dockerfile`, `src/market_stream/kafka_publisher.py` | dry run: 1,054,896 rows, 29/30 symbols (`NSRGY` legitimately quiet) |

**Corrections made along the way:**
- **Port 9098:** the Kafka security group needs an inbound rule for clients. It now allows 9098 from itself, and the EKS stack adds a rule from the EKS cluster security group. Without this nothing could connect.
- **Topic and group ARNs** replace `cluster` with the resource type: `topic/fidelity-ticks/<uuid>/market-ticks` and `group/fidelity-ticks/<uuid>/ticks-processor`. (The earlier "cluster ARN + `/topic/...`" version was wrong and failed live with `GroupAuthorizationFailedError`.)
- **Kafka token provider:** `kafka-python` needs an object with a `token()` method, not a function. Fixed in `kafka_publisher.py` and `msk_auth.py`.
- **IRSA replaced by Pod Identity**, and the EKS L2 construct replaced by L1 constructs (no kubectl Lambda needed with `kubectl apply -k`).

**Still unconfirmed (check at deploy time):**
- Kubernetes version `1.37` is current (`aws eks describe-cluster-versions`).
- `metrics-server` is accepted as an EKS add-on name; otherwise install it with kubectl.
- The replication factor MSK Serverless accepts in `create_topic.py` (defaults to 3; override with `REPLICATION_FACTOR`).
- Replay memory: 1.5 Gi limit is an estimate for ~1M rows.
- Version pins `kafka-python==2.0.2` (Python ≤3.11 only; fine in the image) and `aws-msk-iam-sasl-signer-python==1.0.1`.

**Demo-time throughput (estimates):** with `SIMULATED_WORK_MS=2`, ~125 msg/s per pod at the 250m CPU limit, so the HPA should reach 4 pods and the replay backlog should take ~35–45 minutes to drain. Live market traffic is ~9 msg/s, which one pod handles easily.

## 14. First live run (2026-11-29, ~5:30–11:00 PM PT)

**Worked:** topic `market-ticks` created with 6 partitions; replay published 247,026 rows (Nov 24) in 38 s with 0 failures; consumer and lag check connected with IAM auth. `describe_topics` showed every partition with 3 in-sync copies, leaders on 6 different brokers.

**Fixed during the run:**
- Topic/group ARN format (above), deployed through the pipeline.
- Replay pod `Pending` on `Insufficient memory`: replay cut to one day, 512 Mi request / 900 Mi limit; node group scaled to 2 by hand (the code still says 1, and the node group can't add nodes by itself without a cluster autoscaler).
- Replay used an unpinned, newer `kafka-python` whose sign-in API differs; `scripts/requirements.txt` now pins 2.0.2. The fix didn't take effect until the image tag changed (`TAG=v2`), because the node reused the cached `v1`. `demo_deploy.sh` should use a new tag on every build.

**Side effect:** the consumer wrote the replayed Nov 24 rows back into the live `MarketTicksV2` table. Same keys, so they overwrote the original rows with identical values plus `source: replay`. Next time, write replayed rows to a separate table.

## 15. Switch to MSK Provisioned (decided 2026-11-29)

**Why:** AWS's pricing page confirms MSK Serverless at $0.75 per cluster-hour, about 98% of the Kafka bill whether or not data flows. Three `kafka.t3.small` brokers should cost far less per hour. Like Serverless, a provisioned cluster can't be paused, so it stays demo-only.

**What changed (`infra/lib/kafka-stack.ts`):** `CfnServerlessCluster` → `CfnCluster` with Kafka `3.9.x` (AWS's recommended version), 3 × `kafka.t3.small`, one per zone, 10 GB EBS each, IAM auth only, TLS client-to-broker and between brokers. Same security group, port 9098 rule, IAM statements and ARN format. `create_topic.py` keeps 3 copies per partition, one per broker. Kafka tests updated.

**Unchanged:** the EKS stack, pod roles, consumer, Jobs, manifests and `demo_deploy.sh` (it reads the broker address from the same `BootstrapBrokerStringSaslIam` field).

**To confirm before deploying:**
- The `kafka.t3.small` hourly rate on aws.amazon.com/msk/pricing.
- `kafka.t3.small` accepts only about 1 new connection per broker per second with IAM auth (AWS re:Post). Clients that reconnect quickly may be refused. Fine at this volume.
- A provisioned cluster takes roughly 20–30 minutes to create, longer than Serverless.

**Deploying it:** tear down the current stacks first. CloudFormation would replace the cluster, and the EKS stack's import of the cluster ARN blocks an in-place update.

> **Update (2026-11-29, 11:41 PM PT):** `kafka-provisioned` was merged to `main` without tearing down first. The Serverless EKS stack had already been deleted, and the pipeline began creating the provisioned Kafka cluster and a new EKS stack. Decided to let it finish and demo the provisioned version.

## 16. Real-time S3 copy and an Apache Iceberg table (planned, 2026-11-30)

> **Table format decided 2026-11-30: Apache Iceberg**, switched from Hudi earlier the same night. Iceberg has wider AWS support (Athena can create and `MERGE` into Iceberg tables with plain SQL), partition evolution and hidden partitioning, and is the format most often asked about. The key, partition and upsert design carries over from the Hudi draft.

**Goal:** stop waiting for the nightly `ExportLake` for ticks. MSK Connect copies `market-ticks` to its own S3 bucket every few minutes, and a scheduled job merges those files into an Apache Iceberg table queryable from Athena. The existing data lake bucket is not touched.

**Design:**

```
market-ticks ──▶ MSK Connect S3 sink (consumer group connect-s3-sink) ──▶ s3://<stream bucket>/raw/ticks/dt=…/hour=…/
                                                                   │  gzipped JSON, every ~5 min
                                                                   ▼
                                     Scheduled MERGE INTO (Athena SQL), every 15–60 min
                                                                   │
                                                                   ▼
                                            s3://<stream bucket>/iceberg/market_ticks/
                                                                   │
                                                                   ▼
                                                Glue catalog → Athena (→ QuickSight)
```

**Why two layers:** writing Iceberg straight from Kafka needs an always-on streaming job (Spark, Flink, or an Iceberg sink connector) plus the MSK IAM sign-in library for Java. A raw JSON layer plus a scheduled merge is cheaper at ~9 trades/second, and the Iceberg table can be rebuilt from the raw files if its design changes.

### 16a. New bucket (CDK)

- New bucket, e.g. `fidelity-ticks-stream-<account>-us-east-1`: private, encrypted, versioned.
- `RemovalPolicy.RETAIN`, so the data survives tearing down the Kafka and EKS stacks. It belongs in a stack that stays deployed (e.g. its own `FidelityStreamLakeStack`), not in the demo stacks.
- Prefixes: `raw/ticks/` for the connector, `iceberg/market_ticks/` for the Iceberg table, plus an Athena query results prefix if the merge runs through Athena.

### 16b. MSK Connect S3 sink (decided 2026-11-30, replaces the custom lake-writer)

**Why Kafka Connect:** configuration instead of custom consumer code, and it shows managed connectors. The connector runs in its own consumer group, so it and `ticks-processor` each get every message: Kafka fan-out without changing the producer.

**Pieces (CDK, demo-only, torn down with the Kafka stack):**
- **Connector plugin:** an S3 sink connector JAR zipped and uploaded to S3, registered as `msk.CfnCustomPlugin`. Choices: Confluent's S3 sink (Confluent Community License) or Aiven's (Apache 2.0). A small plugins bucket or prefix is needed for the zip.
- **Connector:** `kafkaconnect.CfnConnector` (MSK Connect), reading `market-ticks` with IAM auth on port 9098, workers in the same 3 subnets, attached to `fidelity-kafka-clients` so the existing 9098 self-rule lets them in.
- **Service execution role:** Kafka `Connect`, `ReadData`, `DescribeTopic`, plus `AlterGroup`/`DescribeGroup` on the connector's group (`connect-<connector name>`) and the Connect internal topics it creates; `s3:PutObject`/`AbortMultipartUpload` on `raw/ticks/*` in the new bucket only.
- **S3 gateway VPC endpoint** (free): MSK Connect workers get no public IP and the default VPC has no NAT, so without it they can't reach S3.
- **Worker logs** to a CloudWatch log group.

**Connector settings to get right:**

| Setting | Value | Why |
|---|---|---|
| Format | JSON, gzip | Matches the existing lake files |
| Partitioner | time-based on the record's `timestamp` field, `dt=YYYY-MM-DD/hour=HH` | Replayed days land in their own folders, not today's |
| File rotation | ~5 minutes or N records | Avoids thousands of tiny files at ~9 trades/second |
| Converters | String key, JSON value without schemas | The producer sends plain JSON |
| Dead-letter topic | `market-ticks-dlq` | Bad records don't stop the connector |
| Capacity | 1 worker, 1 MCU | Enough at this volume |

The record key (`symbol`) and `ts_id` stay in each JSON record, so the merge can match rows. If an ingest timestamp is needed to pick the newest copy of a duplicate, the connector's file name or a Single Message Transform can add one; check what the chosen connector supports.

**Alternative kept for reference:** a custom `lake-writer` consumer on EKS does the same with no hourly charge and no endpoint.

### 16c. Iceberg table

**Raw table:** a Glue table over `raw/ticks/` (JSON, partitioned by `dt` and `hour`, with partition projection like the existing lake tables), so the merge can read new files with SQL.

**Iceberg table**, created once in Athena:

```sql
CREATE TABLE fidelity_stream.market_ticks (
  symbol      string,
  ts_id       string,
  ts          timestamp,
  price       decimal(18,6),
  size        decimal(18,6),
  exchange    string,
  conditions  array<string>,
  source      string,
  ingested_at timestamp
)
PARTITIONED BY (day(ts))
LOCATION 's3://<stream bucket>/iceberg/market_ticks/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet', 'write_compression' = 'zstd');
```

**Scheduled merge** (every 15–60 minutes, only during market hours), reading only recent raw partitions:

```sql
MERGE INTO fidelity_stream.market_ticks t
USING (SELECT * FROM fidelity_stream.raw_ticks WHERE dt >= <last run's date>) s
ON t.symbol = s.symbol AND t.ts_id = s.ts_id
WHEN MATCHED THEN UPDATE SET price = s.price, size = s.size, source = s.source, ingested_at = s.ingested_at
WHEN NOT MATCHED THEN INSERT (...) VALUES (...);
```

| Setting | Value | Why |
|---|---|---|
| Match key | `symbol` + `ts_id` | Same key as `MarketTicksV2`, so replays update rows instead of duplicating them |
| Partition | `day(ts)`, hidden partitioning | Queries filter on the timestamp itself; the layout can change later without rewriting old data |
| Write | `MERGE INTO` | Running the same replay twice creates no duplicates |
| File format and compression | Parquet, `zstd` | Close to gzip's size at much better speed; tick data repeats a lot |
| Catalog | Glue Data Catalog | Athena and Glue Spark both read it |

**How to run the merge:** an EventBridge Scheduler rule calling a small Lambda (or Step Functions) that runs the Athena query in workgroup `fidelity`. Glue Spark with Iceberg is the alternative if the merge outgrows Athena.

**If duplicates arrive in one batch:** `MERGE` fails when two source rows match the same target row. Deduplicate the source first, keeping the latest `ingested_at` per `symbol` + `ts_id`.

### 16d. Table maintenance (replaces Hudi compaction)

Iceberg has no compaction schedule like Hudi's merge-on-read. Instead, run these occasionally (e.g. nightly), from Athena or Glue:

| Task | Athena command | Why |
|---|---|---|
| Merge small files | `OPTIMIZE fidelity_stream.market_ticks REWRITE DATA USING BIN_PACK` | Each 15-minute merge adds small files; this combines them |
| Remove old snapshots and files | `VACUUM fidelity_stream.market_ticks` | Every merge creates a snapshot; this deletes expired ones and unreferenced files |
| Snapshot retention | table properties such as `vacuum_max_snapshot_age_seconds` | Bounds how far back time travel goes |

Glue Data Catalog's managed table optimizers can run compaction and snapshot cleanup automatically instead; check whether they're available for this setup.

At this volume a daily `OPTIMIZE` is plenty. Sorting files by `symbol`, `ts` would help queries further but isn't needed yet.

### 16e. Order and prerequisites

1. **Phase 2** (live stream also publishes to Kafka). Without it, the raw bucket only fills during replays.
2. 16a bucket, then 16b MSK Connect sink (plugin upload, endpoint, connector).
3. 16c raw table, Iceberg table and scheduled merge.
4. 16d maintenance.

**Can start now without Kafka:** an Iceberg table built from the existing lake's `curated/market_ticks/` with `CREATE TABLE AS SELECT` or the same `MERGE`, to learn Iceberg first.

**Scope:** ticks only. Holdings and valuations never go through Kafka, so the nightly `ExportLake` stays for those.

**Cost:** MSK Connect bills per MCU-hour while the connector exists (believed ~$0.11/MCU-hour, not confirmed on AWS's pricing page); 1 MCU adds about $2.60/day, so it's created and deleted with the Kafka stack. The S3 gateway endpoint is free. Athena bills per data scanned, so reading only recent raw partitions keeps each merge cheap; scheduling it only during market hours keeps it down further.

**To confirm before building:**
- MSK Connect's MCU price and minimum capacity.
- The S3 sink connector's version, license, and its settings for record-field time partitioning, rotation and IAM auth against MSK.
- That MSK Connect works with `kafka.t3.small` brokers and their ~1 connection/second IAM limit.
- Athena's Iceberg syntax for this engine version: `MERGE INTO`, `OPTIMIZE`, `VACUUM`, `day()` partitioning, and supported table properties (written above from memory).
- Lake Formation: if the new bucket is registered, grants for the new database and tables, and removing the default IAM access as with the existing lake tables.

**Alternative considered:** Apache Hudi (record keys, upserts, merge-on-read with compaction). It suits the incremental tick feed too; Iceberg was chosen for broader AWS support and SQL-only writes from Athena.
