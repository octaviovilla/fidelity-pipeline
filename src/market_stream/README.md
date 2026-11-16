# Market Stream (EC2: `AlpacaMarketStream`)

> Copied from `i-01268aa996c1f8237:/home/ec2-user` on November 15, 2026. No secrets in these files. The keys live in `/etc/alpaca.env` on the server (not copied).

## Files

| File | Purpose |
|---|---|
| `stream_alpaca.py` | Long-running service. Streams real-time trades for 30 US stocks/ETFs from Alpaca's free IEX feed and batch-writes them to DynamoDB `MarketTicks` |
| `portfolio_valuation.py` | Run by hand. Values the latest Fidelity snapshot using live Alpaca prices from `MarketTicks`, falling back to the snapshot price |
| `alpaca-stream.service` | systemd unit (`Restart=always`, 15 s delay, loads `/etc/alpaca.env`, runs as `ec2-user`) |
| `requirements.txt` | `pip freeze` of the server's venv |
| `PYTHON_VERSION` | Python 3.11.18 (x86_64) |

## `stream_alpaca.py`

**Flow:** `StockDataStream(feed=IEX)` → `handle_trade` appends `{symbol, timestamp, price, size}` to an in-memory buffer → flushes with `batch_writer` when the buffer reaches 25 items (and, intended, every 2 s).

- **Keys:** `ALPACA_API_KEY`, `ALPACA_SECRET_KEY` from environment variables (set by `/etc/alpaca.env`).
- **AWS access:** `dynamodb:BatchWriteItem` / `PutItem` on `MarketTicks`, using the instance role.
- **Symbols (30):** ROL, AAPL, B, AU, GFI, JBS, NSRGY, RL, TSLA, TJX, META, TLK, VZ, NYT, NVO, SNY, INTU, MSFT, ORCL, AMZN, SMCI, IMO, SM, SPY, OXY, MPLX, WES, ATO, NRG, MU.
- **Data only during market hours** (IEX), about 6:30 AM–1:00 PM PT on weekdays.

## `portfolio_valuation.py`

1. Scans `FidelityHoldings` and keeps the newest snapshot per account.
2. For each position, queries `MarketTicks` for the newest tick for that symbol.
3. Prints shares, price, source (Alpaca or Fidelity), value, unrealized P&L, account subtotals and the total.

**AWS access:** `dynamodb:Scan` on `FidelityHoldings`, `dynamodb:Query` on `MarketTicks`.

## Issues found

| # | Severity | Issue | Fix |
|---|---|---|---|
| 1 | High | **The 2-second flusher probably never runs.** `periodic_flusher` is scheduled on `asyncio.get_event_loop()`, but `stream.run()` in alpaca-py starts its own loop with `asyncio.run(...)`. So ticks are written only when 25 accumulate; quiet symbols can sit in memory, and are lost on restart | Start the flusher inside the stream's loop (e.g. run `stream._run_forever()` and the flusher together with `asyncio.gather` in one `asyncio.run`) |
| 2 | Medium | `flush_buffer` makes blocking DynamoDB calls inside the async trade handler, which pauses the websocket during writes | Run it with `asyncio.to_thread(flush_buffer)` |
| 3 | Medium | **Failed writes are dropped.** On a DynamoDB error the batch is logged and discarded | Put the items back in the buffer, or send them to SQS |
| 4 | Medium | Key is `symbol` + `timestamp`. Two trades for the same symbol at the same microsecond overwrite each other | Add the trade ID to the sort key (e.g. `timestamp#trade_id`) |
| 5 | Low | Keys come from a plain-text env file | Read `fidelity-pipeline/alpaca` from Secrets Manager at startup |
| 6 | Low | `MarketTicks` grows forever | Add a TTL attribute (e.g. 30–90 days) |
| 7 | Medium | `portfolio_valuation.py` uses one `scan()` with no pagination. Once `FidelityHoldings` passes 1 MB (hourly snapshots add up), older or newer items are silently missed | Query per account with `ScanIndexForward=False, Limit=1`, or paginate |
| 8 | Low | The latest tick is used however old it is (e.g. last Friday's price on a Monday morning) | Show the tick's age, or fall back to Fidelity if it's older than N minutes |
| 9 | Low | Prints full `account_number` | Mask it to the last 4 digits |
| 10 | Low | `requirements.txt` includes packages the stream doesn't use (`snaptrade-python-sdk`, `pandas`, `numpy`) | Trim to `alpaca-py` and `boto3` for a smaller container |

## Least-privilege role for this server (or a Fargate task)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": ["dynamodb:PutItem", "dynamodb:BatchWriteItem", "dynamodb:Query"],
      "Resource": "arn:aws:dynamodb:us-east-1:<ACCOUNT>:table/MarketTicks" },
    { "Effect": "Allow", "Action": ["dynamodb:Scan", "dynamodb:Query"],
      "Resource": "arn:aws:dynamodb:us-east-1:<ACCOUNT>:table/FidelityHoldings" },
    { "Effect": "Allow", "Action": "secretsmanager:GetSecretValue",
      "Resource": "arn:aws:secretsmanager:us-east-1:<ACCOUNT>:secret:fidelity-pipeline/alpaca-*" }
  ]
}
```
The `FidelityHoldings` statement is only needed if `portfolio_valuation.py` keeps running on the server.

## Running on Fargate later (plan step S2)

- Base image `python:3.11-slim`, install the trimmed requirements, `CMD ["python", "-u", "stream_alpaca.py"]`.
- 0.25 vCPU / 0.5 GB is plenty (the server uses about 170 MB).
- ECS restarts the task if it crashes, replacing `Restart=always`.
- Fix issue 1 first, or ticks will be lost whenever a task stops.
