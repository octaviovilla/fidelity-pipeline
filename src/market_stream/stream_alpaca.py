"""Stream real-time Alpaca IEX trades into DynamoDB MarketTicksV2, and publish them to Kafka.

Fixes vs. the original server version (2026-11-15):
  1. The periodic flush runs in its own background thread, so it works no
     matter which event loop alpaca-py's stream.run() uses.
  2. DynamoDB writes happen off the websocket loop (no blocking in handlers).
  3. Failed writes are put back in the buffer and retried (bounded).
  4. Keys come from Secrets Manager (fidelity-pipeline/alpaca), with the old
     environment variables as a fallback.
  5. On SIGTERM/SIGINT (systemctl stop/restart, ECS stop) the buffer is flushed.
  6. Phase 2 (PLAN_KAFKA_EKS.md): if MSK_BOOTSTRAP_SERVERS is set, each flushed
     batch is also published to the market-ticks Kafka topic. Best effort:
     DynamoDB stays the source of truth, and a Kafka outage (or no cluster at
     all) never blocks, drops or delays the DynamoDB writes. Kafka publish
     failures are counted and logged, not retried.
  7. 2026-11-30: Kafka sends wait for all in-sync copies (acks=all) and keep
     one request in flight per broker, so retries can't reorder a symbol's
     trades. Shutdown allows time for the final Kafka flush, and the summary
     counts confirmed deliveries rather than queued sends.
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
TABLE_NAME = os.environ.get("TICKS_TABLE", "MarketTicksV2")
# The legacy MarketTicks table was deleted on 2026-11-28. Left empty, nothing
# is written to it; the setting remains only so an old task definition that
# still passes LEGACY_TICKS_TABLE doesn't break.
LEGACY_TABLE_NAME = os.environ.get("LEGACY_TICKS_TABLE", "")
TTL_DAYS = int(os.environ.get("TICKS_TTL_DAYS", "90"))
SECRET_ID = os.environ.get("ALPACA_SECRET_ID", "fidelity-pipeline/alpaca")
# Phase 2: empty = Kafka disabled (the stream behaves exactly as before).
MSK_BOOTSTRAP_SERVERS = os.environ.get("MSK_BOOTSTRAP_SERVERS", "").strip()
KAFKA_RETRY_SEC = 60          # after a failed connect, wait this long before trying again

# Shutdown budget. ECS gives the container 30 s (stopTimeout in stream-stack.ts)
# between SIGTERM and a force kill: up to 8 s for the final Kafka flush, 2 s to
# close, the rest for the final DynamoDB flush.
SHUTDOWN_WAIT_SEC = 25
KAFKA_FLUSH_TIMEOUT_SEC = 8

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
    """Return (key_id, secret) from Secrets Manager.

    Falls back to ALPACA_API_KEY / ALPACA_SECRET_KEY for running by hand.
    On Fargate those aren't set, so a Secrets Manager failure stops the task
    with a clear error, and ECS restarts it.
    """
    try:
        resp = boto3.client("secretsmanager", region_name=REGION).get_secret_value(SecretId=SECRET_ID)
        s = json.loads(resp["SecretString"])
        log.info("Loaded Alpaca keys from Secrets Manager (%s)", SECRET_ID)
        return s["ALPACA_API_KEY_ID"], s["ALPACA_API_SECRET_KEY"]
    except Exception as e:  # noqa: BLE001 - log and fall back
        key, secret = os.environ.get("ALPACA_API_KEY"), os.environ.get("ALPACA_SECRET_KEY")
        if key and secret:
            log.warning("Secrets Manager unavailable (%s); using environment variables", type(e).__name__)
            return key, secret
        raise RuntimeError(
            f"Could not read Alpaca keys from Secrets Manager ({SECRET_ID}) and "
            "ALPACA_API_KEY / ALPACA_SECRET_KEY are not set"
        ) from e


# ---------------------------------------------------------------- kafka (Phase 2)
class BestEffortKafkaPublisher:
    """Best-effort publisher for flushed ticks. Never raises into the stream.

    - Disabled entirely when MSK_BOOTSTRAP_SERVERS is empty.
    - Connects lazily on first use, and after a failed connect waits
      KAFKA_RETRY_SEC before trying again, so a missing cluster costs one
      attempt a minute, not one per flush (kafka.t3.small brokers only accept
      ~1 new IAM connection per second each).
    - send() is asynchronous; delivered and failed sends are counted in
      callbacks, so the shutdown summary reflects what Kafka confirmed.
    """

    def __init__(self, bootstrap: str):
        self.bootstrap = bootstrap
        self.enabled = bool(bootstrap)
        self.producer = None
        self.next_attempt = 0.0
        self.queued = 0
        self.delivered = 0
        self.failed = 0

    def _connect(self):
        if self.producer is not None or time.time() < self.next_attempt:
            return self.producer
        try:
            from kafka_publisher import make_producer
            self.producer = make_producer(
                self.bootstrap,
                # send() waits at most 2 s for metadata or buffer space
                # (kafka-python's default is 60 s), so a Kafka problem can
                # never stall the flush thread that writes DynamoDB.
                max_block_ms=2000,
                # One request in flight per broker, so a retried batch can't
                # land after a later one and reorder a symbol's trades.
                max_in_flight_requests_per_connection=1,
            )
            log.info("Kafka publishing enabled (%s)", self.bootstrap.split(",")[0])
        except Exception as e:  # noqa: BLE001
            self.next_attempt = time.time() + KAFKA_RETRY_SEC
            log.warning("Kafka unavailable (%s); DynamoDB writes unaffected, retrying in %ds",
                        type(e).__name__, KAFKA_RETRY_SEC)
        return self.producer

    def publish(self, items):
        if not self.enabled or not items:
            return
        producer = self._connect()
        if producer is None:
            return
        from kafka_publisher import TOPIC_NAME, publish_tick

        def on_delivered(_tick, _metadata):
            self.delivered += 1

        def on_failed(_tick, exc):
            self.failed += 1
            if self.failed % 100 == 1:
                log.warning("Kafka delivery failed (%d so far): %s", self.failed, exc)

        queued_now = 0
        try:
            for item in items:
                tick = {k: v for k, v in item.items() if k != "ttl"}
                publish_tick(producer, TOPIC_NAME, tick, _json_dumps,
                             on_delivered=on_delivered, on_failed=on_failed)
                queued_now += 1
        except Exception as e:  # noqa: BLE001 - e.g. buffer full; drop this batch from Kafka only
            skipped = len(items) - queued_now
            self.failed += skipped
            log.warning("Kafka publish skipped for %d ticks (%s)", skipped, type(e).__name__)
        finally:
            self.queued += queued_now

    def close(self):
        if self.producer is not None:
            try:
                self.producer.flush(timeout=KAFKA_FLUSH_TIMEOUT_SEC)
                self.producer.close(timeout=2)
            except Exception:  # noqa: BLE001
                pass
            unconfirmed = self.queued - self.delivered - self.failed
            log.info("Kafka: %d queued, %d delivered, %d failed, %d unconfirmed at shutdown",
                     self.queued, self.delivered, self.failed, max(unconfirmed, 0))


def _json_dumps(tick):
    def default(o):
        if isinstance(o, Decimal):
            return float(o)
        raise TypeError(f"not JSON serializable: {type(o)}")
    return json.dumps(tick, default=default)


kafka = BestEffortKafkaPublisher(MSK_BOOTSTRAP_SERVERS)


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
        # Only after DynamoDB succeeds, so Kafka never gets ticks DynamoDB lost.
        # A failed DynamoDB write re-queues the batch and it's published when
        # it finally lands.
        kafka.publish(items)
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
    kafka.close()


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
    _flusher.join(timeout=SHUTDOWN_WAIT_SEC)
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
        _flusher.join(timeout=SHUTDOWN_WAIT_SEC)
