"""Stream real-time Alpaca IEX trades into DynamoDB MarketTicks.

Fixes vs. the original server version (2026-11-15):
  1. The periodic flush runs in its own background thread, so it works no
     matter which event loop alpaca-py's stream.run() uses.
  2. DynamoDB writes happen off the websocket loop (no blocking in handlers).
  3. Failed writes are put back in the buffer and retried (bounded).
  4. Keys come from Secrets Manager (fidelity-pipeline/alpaca), with the old
     environment variables as a fallback.
  5. On SIGTERM/SIGINT (systemctl stop/restart, ECS stop) the buffer is flushed.
"""
import json
import logging
import os
import signal
import sys
import threading
import time
from decimal import Decimal

import boto3
from alpaca.data.enums import DataFeed
from alpaca.data.live import StockDataStream

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("market_stream")

REGION = os.environ.get("AWS_REGION", "us-east-1")
# MarketTicksV2 (one item per trade, SK ts_id = "<ISO ts>#<trade id>", 90-day TTL).
# During the switchover the legacy MarketTicks table is written too; set
# LEGACY_TICKS_TABLE="" to stop writing it.
TABLE_NAME = os.environ.get("TICKS_TABLE", "MarketTicksV2")
LEGACY_TABLE_NAME = os.environ.get("LEGACY_TICKS_TABLE", "MarketTicks")
TTL_DAYS = int(os.environ.get("TICKS_TTL_DAYS", "90"))
SECRET_ID = os.environ.get("ALPACA_SECRET_ID", "fidelity-pipeline/alpaca")

BUFFER_MAX_SIZE = 25          # flush early once this many ticks are waiting
FLUSH_INTERVAL_SEC = 2.0      # flush at least this often
MAX_BUFFERED_TICKS = 50_000   # cap so a long DynamoDB outage can't exhaust memory

# Up to 30 US stock/ETF tickers (IEX free feed limit)
SYMBOLS = [
    "ROL", "AAPL", "B", "AU", "GFI", "JBS", "NSRGY", "RL", "TSLA", "TJX",
    "META", "TLK", "VZ", "NYT", "NVO", "SNY", "INTU", "MSFT", "ORCL", "AMZN",
    "SMCI", "IMO", "SM", "SPY", "OXY", "MPLX", "WES", "ATO", "NRG", "MU",
]

_ddb = boto3.resource("dynamodb", region_name=REGION)
table = _ddb.Table(TABLE_NAME)
legacy_table = _ddb.Table(LEGACY_TABLE_NAME) if LEGACY_TABLE_NAME else None


def load_credentials():
    """Return (key_id, secret). Prefer Secrets Manager; fall back to env vars."""
    try:
        resp = boto3.client("secretsmanager", region_name=REGION).get_secret_value(SecretId=SECRET_ID)
        s = json.loads(resp["SecretString"])
        log.info("Loaded Alpaca keys from Secrets Manager (%s)", SECRET_ID)
        return s["ALPACA_API_KEY_ID"], s["ALPACA_API_SECRET_KEY"]
    except Exception as e:  # noqa: BLE001 - log and fall back
        log.warning("Secrets Manager unavailable (%s); falling back to environment variables", type(e).__name__)
        return os.environ["ALPACA_API_KEY"], os.environ["ALPACA_SECRET_KEY"]


# ---------------------------------------------------------------- buffering
_buffer = []
_lock = threading.Lock()
_wake = threading.Event()      # set to trigger an early flush
_stop = threading.Event()


def flush_buffer():
    """Write everything buffered. On failure, put the items back for a retry."""
    with _lock:
        if not _buffer:
            return
        items = _buffer[:]
        _buffer.clear()

    try:
        with table.batch_writer(overwrite_by_pkeys=["symbol", "ts_id"]) as batch:
            for item in items:
                batch.put_item(Item=item)
        if legacy_table is not None:
            with legacy_table.batch_writer(overwrite_by_pkeys=["symbol", "timestamp"]) as batch:
                for item in items:
                    batch.put_item(Item={k: item[k] for k in ("symbol", "timestamp", "price", "size")})
        log.info("Flushed %d ticks to DynamoDB", len(items))
    except Exception as e:  # noqa: BLE001
        with _lock:
            _buffer[:0] = items                      # retry these first next time
            dropped = len(_buffer) - MAX_BUFFERED_TICKS
            if dropped > 0:
                del _buffer[:dropped]                # drop the oldest if over the cap
        log.error("DynamoDB write failed (%s); %d ticks re-queued%s", e, len(items),
                  f", {dropped} oldest dropped" if dropped > 0 else "")


def flusher_thread():
    while not _stop.is_set():
        _wake.wait(FLUSH_INTERVAL_SEC)
        _wake.clear()
        flush_buffer()
    flush_buffer()  # final flush on shutdown


async def handle_trade(data):
    ts = data.timestamp.isoformat()
    trade_id = getattr(data, "id", None)
    # Fall back to price/size if a trade has no id, so the key stays unique enough.
    suffix = str(trade_id) if trade_id is not None else f"{data.price}-{data.size}"
    tick = {
        "symbol": data.symbol,
        "ts_id": f"{ts}#{suffix}",
        "timestamp": ts,
        "price": Decimal(str(data.price)),
        "size": Decimal(str(data.size)),
        "ttl": int(time.time()) + TTL_DAYS * 86400,
    }
    exchange = getattr(data, "exchange", None)
    if exchange:
        tick["exchange"] = str(exchange)
    conditions = getattr(data, "conditions", None)
    if conditions:
        tick["conditions"] = [str(c) for c in conditions]
    with _lock:
        _buffer.append(tick)
        full = len(_buffer) >= BUFFER_MAX_SIZE
    if full:
        _wake.set()   # flush happens in the background thread, not on the websocket loop


# ---------------------------------------------------------------- shutdown
_flusher = threading.Thread(target=flusher_thread, name="flusher", daemon=True)


def shutdown(signum, _frame):
    log.info("Received %s, flushing and exiting", signal.Signals(signum).name)
    _stop.set()
    _wake.set()
    _flusher.join(timeout=10)
    sys.exit(0)


if __name__ == "__main__":
    api_key, secret_key = load_credentials()
    stream = StockDataStream(api_key, secret_key, feed=DataFeed.IEX)
    stream.subscribe_trades(handle_trade, *SYMBOLS)

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    _flusher.start()

    log.info("Starting Alpaca IEX stock stream for %d symbols...", len(SYMBOLS))
    try:
        stream.run()
    finally:
        _stop.set()
        _wake.set()
        _flusher.join(timeout=10)
