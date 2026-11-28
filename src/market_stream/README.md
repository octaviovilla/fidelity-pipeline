# Market Stream (Fargate: ECS service `market-stream`, cluster `fidelity-stream`)

> Originally copied from `i-01268aa996c1f8237:/home/ec2-user` on November 15, 2026. That EC2 instance was retired on 2026-11-28 (terminated, along with its security group and key pair) — this same code has run as the sole stream writer on Fargate since the 2026-11-24 handoff, built by CDK from this directory (`infra/lib/stream-stack.ts`) into the `stream` container. Keys come from Secrets Manager (`fidelity-pipeline/alpaca`, `ALPACA_SECRET_ID`), not `/etc/alpaca.env` — that file only existed on the retired EC2 instance.

Issues 5 (plain-text keys) and 10 (packages the stream doesn't use) below are fixed. The rest reflect the code as it still runs today.

## Files

| File | Purpose |
|---|---|
| `stream_alpaca.py` | Long-running service. Streams real-time trades for 30 US stocks/ETFs from Alpaca's free IEX feed and batch-writes them to DynamoDB `MarketTicksV2` |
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

## Running on Fargate (current, since 2026-11-24)

- Base image `public.ecr.aws/docker/library/python:3.11-slim` (switched from Docker Hub after a CodeBuild pull-rate-limit failure), trimmed requirements, `CMD ["python", "-u", "stream_alpaca.py"]`.
- 0.25 vCPU / 0.5 GB (the server used about 170 MB; the Fargate task definition matches that headroom).
- ECS restarts the task if it crashes, replacing `Restart=always`. ECS only checks process liveness, not whether trades are actually being flushed — that gap is why the `market-stream-no-trades-flushed` CloudWatch alarm exists (see the top-level README's Monitoring section).
- Issue 1 (the 2-second flusher) is still open — ticks can still be lost if a task stops between 25-item flushes.
- Alpaca's free data plan allows only **one live connection per account**, which is why the 2026-11-24 cutover was a direct EC2→Fargate handoff rather than a side-by-side trial run.
