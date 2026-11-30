# Market Stream (Fargate: ECS service `market-stream`, cluster `fidelity-stream`)

> Originally copied from `i-01268aa996c1f8237:/home/ec2-user` on November 15, 2026. That EC2 instance was retired on 2026-11-28 (terminated, along with its security group and key pair) — this same code has run as the sole stream writer on Fargate since the 2026-11-24 handoff, built by CDK from this directory (`infra/lib/stream-stack.ts`) into the `stream` container. Keys come from Secrets Manager (`fidelity-pipeline/alpaca`, `ALPACA_SECRET_ID`), not `/etc/alpaca.env` — that file only existed on the retired EC2 instance.

Issues 5 (plain-text keys) and 10 (packages the stream doesn't use) below are fixed. The rest reflect the code as it still runs today.

> **2026-11-30 — Phase 2 ([PLAN_KAFKA_EKS.md](../../PLAN_KAFKA_EKS.md)):** after each successful DynamoDB flush, the stream also publishes the same batch to the Kafka topic `market-ticks`, when `MSK_BOOTSTRAP_SERVERS` is set. DynamoDB is still the source of truth; see "Kafka publishing" below.

## Files

| File | Purpose |
|---|---|
| `stream_alpaca.py` | Long-running service. Streams real-time trades for 30 US stocks/ETFs from Alpaca's free IEX feed and batch-writes them to DynamoDB `MarketTicksV2`, then (Phase 2) publishes each flushed batch to Kafka |
| `kafka_publisher.py` | Shared Kafka producer with MSK IAM sign-in (`aws-msk-iam-sasl-signer-python`), keyed by `symbol`, with delivery-failure callbacks. Used by the stream and by `scripts/replay_market_ticks.py` |
| `Dockerfile`, `.dockerignore`, `requirements-container.txt` | Fargate image (arm64, Python 3.11). `.dockerignore` excludes everything not listed, so new files must be added there too |
| `portfolio_valuation.py` | Run by hand. Values the latest Fidelity snapshot using live Alpaca prices from `MarketTicksV2`, falling back to the snapshot price |
| `alpaca-stream.service` | **Historical only** — systemd unit used on the retired EC2 instance (`Restart=always`, 15 s delay, loads `/etc/alpaca.env`, runs as `ec2-user`). Fargate runs the same script via the Dockerfile's `CMD`, not this unit |
| `requirements.txt` | `pip freeze` of the server's venv |
| `PYTHON_VERSION` | Python 3.11.18 (x86_64) |

## `stream_alpaca.py`

**Flow:** `StockDataStream(feed=IEX)` → `handle_trade` appends `{symbol, ts_id, price, size, exchange, conditions, ttl}` to an in-memory buffer → flushes with `batch_writer` when the buffer reaches 25 items (and, intended, every 2 s).

- **Keys:** read from Secrets Manager (`fidelity-pipeline/alpaca`, via `ALPACA_SECRET_ID`) at startup.
- **AWS access:** `dynamodb:BatchWriteItem` / `PutItem` on `MarketTicksV2` only, using `MarketStreamRole` (the task role; EC2/instance-profile trust was removed 2026-11-28).
- **Symbols (30):** ROL, AAPL, B, AU, GFI, JBS, NSRGY, RL, TSLA, TJX, META, TLK, VZ, NYT, NVO, SNY, INTU, MSFT, ORCL, AMZN, SMCI, IMO, SM, SPY, OXY, MPLX, WES, ATO, NRG, MU.
- **Data only during market hours** (IEX), about 6:30 AM–1:00 PM PT on weekdays.

## Kafka publishing (Phase 2, since 2026-11-30)

| Setting | Where | Effect |
|---|---|---|
| `MSK_BOOTSTRAP_SERVERS` | Task environment, from `mskBootstrapServers` in `infra/cdk.json` | Empty = Kafka off; the stream behaves exactly as before |
| `MARKET_TICKS_TOPIC` | Task environment | `market-ticks` |

How it stays out of DynamoDB's way:
- **Order:** a batch is published only after DynamoDB has saved it. A failed DynamoDB write is re-queued as before and published once it lands.
- **Best effort:** connection failures are logged (`Kafka unavailable`) and retried once a minute; delivery failures are counted and logged, not retried.
- **No stalls:** `max_block_ms=2000`, so a send waits at most 2 s for Kafka (default is 60 s).
- **Durability and order:** `acks="all"` (a send counts only once every in-sync copy has it) and one request in flight per broker, so a retry can't reorder a symbol's trades.
- **Shutdown:** after `SIGTERM`, the stream waits up to 25 s (ECS allows 30): the final DynamoDB flush, then up to 8 s to flush Kafka. It logs `Kafka: N queued, N delivered, N failed, N unconfirmed at shutdown`; `delivered` counts broker confirmations, not just sends.
- **Class name:** `BestEffortKafkaPublisher` (was `KafkaSidecar`; it's a helper object in the same process, not a sidecar container).
- **What's sent:** the DynamoDB item minus `ttl`, as JSON (decimals as floats), keyed by `symbol`.
- **Library pins:** `kafka-python==2.0.2` and `aws-msk-iam-sasl-signer-python==1.0.1`. The sign-in code uses 2.0.2's token-provider API; newer `kafka-python` versions changed it.
- **Connection limit:** `kafka.t3.small` brokers accept about one new IAM connection per second each, which the once-a-minute retry respects.

To turn it off: empty `mskBootstrapServers` in `infra/cdk.json` and merge. Do that **before** deleting the Kafka stack, or CloudFormation refuses to delete exports the stream stack still uses.

## `portfolio_valuation.py`

1. Scans `FidelityHoldings` and keeps the newest snapshot per account.
2. For each position, queries `MarketTicksV2` for the newest tick for that symbol (override with `TICKS_TABLE`).
3. Prints shares, price, source (Alpaca or Fidelity), value, unrealized P&L, account subtotals and the total.

**AWS access:** `dynamodb:Scan` on `FidelityHoldings`, `dynamodb:Query` on `MarketTicksV2`.

## Issues found

> Logged November 15, 2026 against the original EC2 code. Status noted per item — most are still open since this is the same code, just running on Fargate now.

| # | Severity | Issue | Fix |
|---|---|---|---|
| 1 | High | **The 2-second flusher probably never runs.** `periodic_flusher` is scheduled on `asyncio.get_event_loop()`, but `stream.run()` in alpaca-py starts its own loop with `asyncio.run(...)`. So ticks are written only when 25 accumulate; quiet symbols can sit in memory, and are lost on restart | Start the flusher inside the stream's loop (e.g. run `stream._run_forever()` and the flusher together with `asyncio.gather` in one `asyncio.run`). **Still open as of 2026-11-28** |
| 2 | Medium | `flush_buffer` makes blocking DynamoDB calls inside the async trade handler, which pauses the websocket during writes | Run it with `asyncio.to_thread(flush_buffer)` |
| 3 | Medium | **Failed writes are dropped.** On a DynamoDB error the batch is logged and discarded | Put the items back in the buffer, or send them to SQS |
| 4 | Medium | Key was `symbol` + `timestamp` on the legacy `MarketTicks` table. Two trades for the same symbol at the same microsecond overwrote each other | ✅ Fixed by `MarketTicksV2`'s `ts_id` sort key (`timestamp#trade_id`) |
| 5 | Low | Keys come from a plain-text env file | ✅ Fixed 2026-11-15/2026-11-24: reads `fidelity-pipeline/alpaca` from Secrets Manager at startup |
| 6 | Low | `MarketTicks` grows forever | ✅ Fixed: `MarketTicksV2` has a 90-day TTL. `MarketTicks` itself was backed up and deleted 2026-11-28 |
| 7 | Medium | `portfolio_valuation.py` uses one `scan()` with no pagination. Once `FidelityHoldings` passes 1 MB (hourly snapshots add up), older or newer items are silently missed | Query per account with `ScanIndexForward=False, Limit=1`, or paginate |
| 8 | Low | The latest tick is used however old it is (e.g. last Friday's price on a Monday morning) | Show the tick's age, or fall back to Fidelity if it's older than N minutes |
| 9 | Low | Prints full `account_number` | Mask it to the last 4 digits |
| 10 | Low | `requirements.txt` includes packages the stream doesn't use (`snaptrade-python-sdk`, `pandas`, `numpy`) | Check whether the Fargate container's trimmed requirements still carry this; not re-verified in this pass |

## Least-privilege role for the Fargate task (`MarketStreamRole`)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": ["dynamodb:PutItem", "dynamodb:BatchWriteItem", "dynamodb:Query"],
      "Resource": "arn:aws:dynamodb:us-east-1:<ACCOUNT>:table/MarketTicksV2" },
    { "Effect": "Allow", "Action": ["dynamodb:Scan", "dynamodb:Query"],
      "Resource": "arn:aws:dynamodb:us-east-1:<ACCOUNT>:table/FidelityHoldings" },
    { "Effect": "Allow", "Action": "secretsmanager:GetSecretValue",
      "Resource": "arn:aws:secretsmanager:us-east-1:<ACCOUNT>:secret:fidelity-pipeline/alpaca-*" }
  ]
}
```
The `FidelityHoldings` statement is only needed if `portfolio_valuation.py` is run (by hand, locally) — the deployed `MarketStreamRole` doesn't grant it, since only `stream_alpaca.py` runs continuously on Fargate.

With Kafka on, CDK adds one more statement to `MarketStreamRole`: `kafka-cluster:Connect`, `DescribeTopic` and `WriteData` on the `fidelity-ticks` cluster and the `market-ticks` topic only (no read, no consumer groups). The task also carries the `fidelity-kafka-clients` security group, which lets it reach the brokers on port 9098.

## Running on Fargate (current, since 2026-11-24)

- Base image `public.ecr.aws/docker/library/python:3.11-slim` (switched from Docker Hub after a CodeBuild pull-rate-limit failure), trimmed requirements, `CMD ["python", "-u", "stream_alpaca.py"]`.
- 0.25 vCPU / 0.5 GB (the server used about 170 MB; the Fargate task definition matches that headroom).
- ECS restarts the task if it crashes, replacing `Restart=always`. ECS only checks process liveness, not whether trades are actually being flushed — that gap is why the `market-stream-no-trades-flushed` CloudWatch alarm exists (see the top-level README's Monitoring section).
- Phase 2 Kafka publishing runs inside the same flush thread, after the DynamoDB write (see above).
- Issue 1 (the 2-second flusher) is still open — ticks can still be lost if a task stops between 25-item flushes.
- Alpaca's free data plan allows only **one live connection per account**, which is why the 2026-11-24 cutover was a direct EC2→Fargate handoff rather than a side-by-side trial run.
