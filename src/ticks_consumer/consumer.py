"""Kafka consumer for market-ticks (PLAN_KAFKA_EKS.md Phase 3, revised 2026-11-30).

Runs as a Kubernetes Deployment on EKS, in consumer group ticks-processor.
Kafka splits the topic's 6 partitions between however many pods are running.

What it writes (it no longer writes MarketTicksV2, which the live stream
already writes; writing it here too duplicated every live trade):

  1. S3, raw/ticks/dt=YYYY-MM-DD/hour=HH/: every validated tick, as gzipped
     JSON Lines. The raw feed for the Iceberg table (plan section 16).
  2. DynamoDB LatestPrices: one row per symbol with the newest trade. A
     conditional write only replaces a row with a newer trade, so replays of
     old data and re-reads after a crash change nothing.
  3. DynamoDB TicksDeadLetter + S3 rejected/: records that failed
     validation, with the reason.

Ticks are buffered and flushed to S3 every FLUSH_INTERVAL_SEC (or at
FLUSH_MAX_RECORDS), so files are a few minutes long instead of one per
poll. Kafka offsets are committed only after a flush succeeds. If a pod
dies, the next owner of its partitions re-reads everything since the last
flush. Each S3 file has a unique name, so a re-read writes a second file
with the same ticks: at-least-once into S3. The Iceberg MERGE deduplicates
on symbol + ts_id, so the table itself has no duplicates.

Health: HTTP on HEALTH_PORT returns 200 while the poll loop is alive and
503 if it hasn't completed a poll in STALE_AFTER_SEC (liveness probe).

AWS credentials come from EKS Pod Identity (service account ticks-consumer).
"""
import gzip
import json
import logging
import os
import signal
import threading
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, HTTPServer

import boto3
from botocore.exceptions import ClientError
from kafka import KafkaConsumer

from msk_auth import kafka_auth_kwargs
from validation import validate

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("ticks_consumer")

REGION = os.environ.get("AWS_REGION", "us-east-1")
TOPIC = os.environ.get("MARKET_TICKS_TOPIC", "market-ticks")
GROUP_ID = os.environ.get("CONSUMER_GROUP", "ticks-processor")
STREAM_BUCKET = os.environ["STREAM_BUCKET"]
LATEST_PRICES_TABLE = os.environ.get("LATEST_PRICES_TABLE", "LatestPrices")
DLQ_TABLE = os.environ.get("DLQ_TABLE", "TicksDeadLetter")
FLUSH_INTERVAL_SEC = float(os.environ.get("FLUSH_INTERVAL_SEC", "300"))
FLUSH_MAX_RECORDS = int(os.environ.get("FLUSH_MAX_RECORDS", "50000"))
MAX_POLL_RECORDS = int(os.environ.get("MAX_POLL_RECORDS", "500"))
HEALTH_PORT = int(os.environ.get("HEALTH_PORT", "8080"))
STALE_AFTER_SEC = int(os.environ.get("STALE_AFTER_SEC", "120"))
DLQ_TTL_DAYS = 30
POD_NAME = os.environ.get("POD_NAME", "ticks-consumer")
# Optional extra CPU work per record, to make HPA scaling visible in a demo.
SIMULATED_WORK_MS = float(os.environ.get("SIMULATED_WORK_MS", "0"))


# ----------------------------------------------------------------- health
_last_poll = time.time()
_stop = threading.Event()


class _Health(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802 - http.server naming
        age = time.time() - _last_poll
        healthy = age < STALE_AFTER_SEC and not _stop.is_set()
        self.send_response(200 if healthy else 503)
        self.end_headers()
        self.wfile.write(json.dumps({"last_poll_age_sec": round(age, 1)}).encode())

    def log_message(self, *_args):
        pass


def _start_health_server():
    server = HTTPServer(("0.0.0.0", HEALTH_PORT), _Health)
    threading.Thread(target=server.serve_forever, name="health", daemon=True).start()


# ----------------------------------------------------------------- writers
def _json_default(o):
    if isinstance(o, Decimal):
        return float(o)
    raise TypeError(f"not JSON serializable: {type(o)}")


def _gzip_lines(rows) -> bytes:
    return gzip.compress("".join(json.dumps(r, default=_json_default) + "\n" for r in rows).encode())


class Sink:
    """Buffers validated ticks and rejects; flushes them to S3 and DynamoDB."""

    def __init__(self):
        self.s3 = boto3.client("s3", region_name=REGION)
        ddb = boto3.resource("dynamodb", region_name=REGION)
        self.latest = ddb.Table(LATEST_PRICES_TABLE)
        self.dlq = ddb.Table(DLQ_TABLE)
        self.ticks = []
        self.rejects = []
        self.last_flush = time.time()

    def add_tick(self, item):
        self.ticks.append(item)

    def add_reject(self, reject):
        self.rejects.append(reject)

    def due(self) -> bool:
        pending = len(self.ticks) + len(self.rejects)
        return pending > 0 and (
            pending >= FLUSH_MAX_RECORDS or time.time() - self.last_flush >= FLUSH_INTERVAL_SEC
        )

    def flush(self):
        """Write everything buffered. Raises on failure; the caller then doesn't commit."""
        ticks, rejects = self.ticks, self.rejects
        if ticks:
            self._write_raw(ticks)
            self._update_latest(ticks)
        if rejects:
            self._write_rejects(rejects)
        self.ticks, self.rejects = [], []
        self.last_flush = time.time()
        return len(ticks), len(rejects)

    def _write_raw(self, ticks):
        """One gzipped JSON Lines file per trade date and hour."""
        ingested_at = datetime.now(timezone.utc).isoformat()
        groups = defaultdict(list)
        for t in ticks:
            ts = datetime.fromisoformat(t["timestamp"])
            groups[(ts.strftime("%Y-%m-%d"), ts.strftime("%H"))].append({**t, "ingested_at": ingested_at})
        for (dt, hour), rows in groups.items():
            key = f"raw/ticks/dt={dt}/hour={hour}/{int(time.time())}-{POD_NAME}-{uuid.uuid4().hex[:8]}.json.gz"
            self.s3.put_object(Bucket=STREAM_BUCKET, Key=key, Body=_gzip_lines(rows),
                               ContentType="application/json", ContentEncoding="gzip")

    def _update_latest(self, ticks):
        """Newest trade per symbol in this batch; only replaces an older stored trade."""
        newest = {}
        for t in ticks:
            cur = newest.get(t["symbol"])
            if cur is None or t["ts_id"] > cur["ts_id"]:
                newest[t["symbol"]] = t
        for t in newest.values():
            item = {
                "symbol": t["symbol"],
                "ts_id": t["ts_id"],          # ISO timestamp first, so it sorts by time
                "timestamp": t["timestamp"],
                "price": t["price"],
                "size": t["size"],
                "updated_at": int(time.time()),
            }
            if "exchange" in t:
                item["exchange"] = t["exchange"]
            if "source" in t:
                item["source"] = t["source"]
            try:
                self.latest.put_item(
                    Item=item,
                    ConditionExpression="attribute_not_exists(ts_id) OR ts_id < :new",
                    ExpressionAttributeValues={":new": t["ts_id"]},
                )
            except ClientError as e:
                if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
                # stored trade is the same or newer (replay or re-read): leave it

    def _write_rejects(self, rejects):
        ttl = int(time.time()) + DLQ_TTL_DAYS * 86400
        with self.dlq.batch_writer(overwrite_by_pkeys=["source_partition", "offset"]) as batch:
            for r in rejects:
                batch.put_item(Item={**r, "ttl": ttl})
        dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        key = f"rejected/dt={dt}/{int(time.time())}-{POD_NAME}-{uuid.uuid4().hex[:8]}.json.gz"
        self.s3.put_object(Bucket=STREAM_BUCKET, Key=key, Body=_gzip_lines(rejects),
                           ContentType="application/json", ContentEncoding="gzip")
        for r in rejects[:5]:
            log.warning("Rejected %s@%s: %s", r["source_partition"], r["offset"], r["error"])


# ----------------------------------------------------------------- main loop
def _burn_cpu(ms: float):
    end = time.perf_counter() + ms / 1000
    while time.perf_counter() < end:
        pass


def main():
    global _last_poll

    sink = Sink()
    consumer = KafkaConsumer(
        TOPIC,
        **kafka_auth_kwargs(),
        client_id=POD_NAME,                 # lag_check.py shows which pod owns which partitions
        group_id=GROUP_ID,
        enable_auto_commit=False,           # commit only after a flush succeeds
        auto_offset_reset="earliest",
        max_poll_records=MAX_POLL_RECORDS,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: v,     # decode below, so bad JSON is a reject, not a crash
    )

    def shutdown(signum, _frame):
        log.info("Received %s, flushing and leaving the group", signal.Signals(signum).name)
        _stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    _start_health_server()
    log.info("Consuming %s as group %s -> s3://%s, %s, %s",
             TOPIC, GROUP_ID, STREAM_BUCKET, LATEST_PRICES_TABLE, DLQ_TABLE)

    unknown_seen = set()
    try:
        while not _stop.is_set():
            batches = consumer.poll(timeout_ms=1000)
            _last_poll = time.time()

            for tp, records in batches.items():
                for rec in records:
                    try:
                        raw, parse_error = json.loads(rec.value), None
                    except (ValueError, UnicodeDecodeError) as e:
                        raw, parse_error = None, f"invalid JSON: {e}"
                    result = validate(raw) if parse_error is None else None
                    if result is not None and result.ok:
                        sink.add_tick(result.item)
                        unknown_seen.update(result.unknown_fields)
                    else:
                        sink.add_reject({
                            "source_partition": f"{tp.topic}-{tp.partition}",
                            "offset": rec.offset,
                            "error": parse_error or result.error,
                            "raw": rec.value.decode("utf-8", "replace")[:4000],
                            "received_at": int(time.time()),
                        })
                    if SIMULATED_WORK_MS:
                        _burn_cpu(SIMULATED_WORK_MS)

            if sink.due():
                # Write first, then commit. If a write raises, nothing is
                # committed and the records are re-read after the restart.
                n_ok, n_bad = sink.flush()
                consumer.commit()
                log.info("Flushed %d ticks to s3://%s/raw/ticks, %d rejected; offsets committed",
                         n_ok, STREAM_BUCKET, n_bad)
                if unknown_seen:
                    log.info("Ignored unrecognized fields: %s", ", ".join(sorted(unknown_seen)))
                    unknown_seen.clear()
    finally:
        # Final flush on shutdown so a rolling restart doesn't redo minutes of work.
        try:
            if sink.ticks or sink.rejects:
                n_ok, n_bad = sink.flush()
                consumer.commit()
                log.info("Final flush: %d ticks, %d rejected", n_ok, n_bad)
        except Exception as e:  # noqa: BLE001 - not committed, so the records are re-read
            log.error("Final flush failed (%s); records will be re-read", e)
        consumer.close()
        log.info("Consumer closed")


if __name__ == "__main__":
    main()
