"""Kafka consumer for market-ticks (PLAN_KAFKA_EKS.md Phase 3).

Runs as a Kubernetes Deployment on EKS, in consumer group ticks-processor.
Kafka splits the topic's 6 partitions between however many pods are running,
which is what Phase 4 demonstrates.

For each batch it:
  1. validates every record (validation.py)
  2. writes valid ones to DynamoDB MarketTicksV2
  3. writes rejected ones to DynamoDB TicksDeadLetter (if configured), else logs them
  4. commits the Kafka offsets only after the writes succeed

Offsets are committed manually, after the write. If a pod dies mid-batch,
the next owner of that partition re-reads the uncommitted records. Writes
are idempotent (same symbol + ts_id overwrites), so a re-read can't create
duplicates. That's at-least-once delivery with effectively-once results.

Health: an HTTP endpoint on HEALTH_PORT returns 200 while the poll loop is
alive and 503 if it hasn't completed a poll in STALE_AFTER_SEC. The
Kubernetes liveness probe uses it, so a stuck consumer gets restarted.

AWS credentials come from EKS Pod Identity (service account ticks-consumer).
"""
import json
import logging
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import boto3
from kafka import KafkaConsumer

from msk_auth import kafka_auth_kwargs
from validation import validate

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("ticks_consumer")

REGION = os.environ.get("AWS_REGION", "us-east-1")
TOPIC = os.environ.get("MARKET_TICKS_TOPIC", "market-ticks")
GROUP_ID = os.environ.get("CONSUMER_GROUP", "ticks-processor")
TICKS_TABLE = os.environ.get("TICKS_TABLE", "MarketTicksV2")
DLQ_TABLE = os.environ.get("DLQ_TABLE", "")  # empty = log rejected records only
MAX_POLL_RECORDS = int(os.environ.get("MAX_POLL_RECORDS", "500"))
HEALTH_PORT = int(os.environ.get("HEALTH_PORT", "8080"))
STALE_AFTER_SEC = int(os.environ.get("STALE_AFTER_SEC", "120"))
# Optional extra CPU work per record, to make HPA scaling visible in a demo.
# Leave at 0 normally; e.g. 2 burns ~2 ms per record.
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

    def log_message(self, *_args):  # keep probe hits out of the logs
        pass


def _start_health_server():
    server = HTTPServer(("0.0.0.0", HEALTH_PORT), _Health)
    threading.Thread(target=server.serve_forever, name="health", daemon=True).start()


# ----------------------------------------------------------------- main loop
def _burn_cpu(ms: float):
    end = time.perf_counter() + ms / 1000
    while time.perf_counter() < end:
        pass


def _write(table, items, keys):
    with table.batch_writer(overwrite_by_pkeys=keys) as batch:
        for item in items:
            batch.put_item(Item=item)


def main():
    global _last_poll

    ddb = boto3.resource("dynamodb", region_name=REGION)
    ticks = ddb.Table(TICKS_TABLE)
    dlq = ddb.Table(DLQ_TABLE) if DLQ_TABLE else None

    consumer = KafkaConsumer(
        TOPIC,
        **kafka_auth_kwargs(),
        # The pod name, so lag_check.py can show which pod owns which partitions.
        client_id=os.environ.get("POD_NAME", "ticks-consumer"),
        group_id=GROUP_ID,
        enable_auto_commit=False,          # commit only after DynamoDB writes succeed
        auto_offset_reset="earliest",      # a new group starts from the beginning of the topic
        max_poll_records=MAX_POLL_RECORDS,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: v,    # decode in validate's caller, so bad JSON is a DLQ record, not a crash
    )

    def shutdown(signum, _frame):
        log.info("Received %s, finishing the current batch and leaving the group", signal.Signals(signum).name)
        _stop.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    _start_health_server()
    log.info("Consuming %s as group %s", TOPIC, GROUP_ID)

    try:
        while not _stop.is_set():
            batches = consumer.poll(timeout_ms=1000)
            _last_poll = time.time()
            if not batches:
                continue

            good, bad, unknown_seen = [], [], set()
            for tp, records in batches.items():
                for rec in records:
                    try:
                        raw = json.loads(rec.value)
                    except (ValueError, UnicodeDecodeError) as e:
                        raw, parse_error = None, f"invalid JSON: {e}"
                    else:
                        parse_error = None

                    result = validate(raw) if parse_error is None else None
                    if result is not None and result.ok:
                        good.append(result.item)
                        unknown_seen.update(result.unknown_fields)
                    else:
                        bad.append({
                            "source_partition": f"{tp.topic}-{tp.partition}",
                            "offset": rec.offset,
                            "error": parse_error or result.error,
                            "raw": rec.value.decode("utf-8", "replace")[:4000],
                            "received_at": int(time.time()),
                        })
                    if SIMULATED_WORK_MS:
                        _burn_cpu(SIMULATED_WORK_MS)

            # Write first, then commit. If a write raises, nothing is committed
            # and the batch is redelivered after the pod restarts.
            if good:
                _write(ticks, good, ["symbol", "ts_id"])
            if bad:
                if dlq is not None:
                    _write(dlq, bad, ["source_partition", "offset"])
                for b in bad[:5]:
                    log.warning("Rejected %s@%s: %s", b["source_partition"], b["offset"], b["error"])
            consumer.commit()

            partitions = sorted(f"{tp.partition}" for tp in batches)
            log.info("Committed %d valid, %d rejected from partitions %s",
                     len(good), len(bad), ",".join(partitions))
            if unknown_seen:
                log.info("Ignored unrecognized fields: %s", ", ".join(sorted(unknown_seen)))
    finally:
        # close() leaves the group cleanly, so Kafka rebalances immediately
        # instead of waiting for this member's session to time out.
        consumer.close()
        log.info("Consumer closed")


if __name__ == "__main__":
    main()
