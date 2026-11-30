#!/usr/bin/env python3
"""Replay historical market_ticks from the S3 lake onto the market-ticks Kafka topic.

Why: Alpaca's free IEX feed only carries data during US market hours
(~6:30 AM-1:00 PM PT, weekdays). This script lets Kafka concepts (partitions,
consumer groups, lag) be demoed any day/time by republishing already-captured
ticks from the S3 lake (`curated/market_ticks/dt=YYYY-MM-DD/`) -- see
PLAN_KAFKA_EKS.md Phase 1b.

This is a by-hand demo/ops utility, like portfolio_valuation.py -- not
scheduled, not CDK-managed, and it never touches DynamoDB or the lake itself.
It only publishes to Kafka, exactly like stream_alpaca.py does, so everything
downstream (consumer validation, DynamoDB write, DLQ) is exercised unmodified.

Usage:
    python scripts/replay_market_ticks.py
    python scripts/replay_market_ticks.py --days 2026-11-23:2026-11-27 --speed 10
    python scripts/replay_market_ticks.py --days 2026-11-23:2026-11-27 --speed 0   # as fast as possible
    python scripts/replay_market_ticks.py --days 2026-11-23:2026-11-27 --dry-run   # read + sort only, no publish

Requires AWS credentials with:
  - s3:GetObject on the lake bucket's curated/market_ticks/ prefix
  - kafka-cluster:Connect / WriteData / DescribeTopic on the market-ticks topic
    (same actions as MarketStreamRole, see PLAN_KAFKA_EKS.md Phase 2)
"""
import argparse
import gzip
import json
import logging
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src" / "market_stream"))
from kafka_publisher import DeliveryError, TOPIC_NAME, make_producer, publish_tick  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("replay_market_ticks")

REGION = "us-east-1"
LAKE_PREFIX = "curated/market_ticks"
REPLAY_SOURCE_TAG = "replay"  # tags every republished record; never mixed silently with live trades
DEFAULT_SPEED = 10.0
MAX_GAP_SLEEP_SEC = 1.0  # cap any single paced sleep so overnight/weekend/quiet-symbol gaps don't stall the replay
MAX_CONSECUTIVE_FAILURES = 5  # abort the replay if delivery is clearly broken, rather than silently losing thousands of rows
PROGRESS_EVERY = 500


def _default_last_week() -> tuple[date, date]:
    """Last Mon-Fri relative to today, matching the plan's 'last week' framing."""
    today = date.today()
    this_monday = today - timedelta(days=today.weekday())
    last_monday = this_monday - timedelta(days=7)
    return last_monday, last_monday + timedelta(days=4)


def _parse_day_range(spec: str) -> tuple[date, date]:
    start_s, _, end_s = spec.partition(":")
    start = datetime.strptime(start_s, "%Y-%m-%d").date()
    end = datetime.strptime(end_s, "%Y-%m-%d").date() if end_s else start
    if end < start:
        raise ValueError(f"end date {end} is before start date {start}")
    return start, end


def _daterange(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def find_lake_bucket(s3) -> str:
    """Locate the fidelity lake bucket (fidelity-lake-<acct>-us-east-1) by name prefix.

    Avoids hardcoding the account id. Falls back to the LAKE_BUCKET env var if set.
    """
    import os

    if os.environ.get("LAKE_BUCKET"):
        return os.environ["LAKE_BUCKET"]
    resp = s3.list_buckets()
    candidates = [b["Name"] for b in resp.get("Buckets", []) if b["Name"].startswith("fidelity-lake-")]
    if not candidates:
        raise RuntimeError(
            "No bucket matching 'fidelity-lake-*' found. Set LAKE_BUCKET explicitly."
        )
    if len(candidates) > 1:
        log.warning("Multiple fidelity-lake-* buckets found; using the first: %s", candidates[0])
    return candidates[0]


@dataclass
class ReplayStats:
    rows_read: int = 0
    rows_published: int = 0
    rows_failed: int = 0
    symbols: set = None

    def __post_init__(self):
        if self.symbols is None:
            self.symbols = set()


def load_day(s3, bucket: str, day: date, stats: ReplayStats):
    """Yield tick dicts for one UTC day's lake export, tagged as replay."""
    prefix = f"{LAKE_PREFIX}/dt={day.isoformat()}/"
    paginator = s3.get_paginator("list_objects_v2")
    found_any = False
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            found_any = True
            key = obj["Key"]
            if not key.endswith(".json.gz"):
                continue
            log.info("Reading s3://%s/%s", bucket, key)
            body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
            text = gzip.decompress(body).decode("utf-8")
            for line in text.splitlines():
                line = line.strip()
                if not line:
                    continue
                row = json.loads(line)
                row["source"] = REPLAY_SOURCE_TAG
                stats.rows_read += 1
                stats.symbols.add(row.get("symbol"))
                yield row
    if not found_any:
        log.warning("No lake objects found under s3://%s/%s (holiday, or not exported yet?)", bucket, prefix)


def _sort_key(row: dict) -> str:
    # ts_id = "<ISO timestamp>#<trade id>" -- preserves original ordering within
    # and across symbols when sorted lexicographically (ISO 8601 sorts correctly).
    return row.get("ts_id") or row.get("timestamp", "")


def _parse_ts(row: dict) -> datetime | None:
    ts = row.get("timestamp")
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def _json_dumps(row: dict) -> str:
    """Decimal-safe JSON encoder, matching the Decimal types DynamoDB exports use."""
    def default(o):
        if isinstance(o, Decimal):
            return float(o)
        raise TypeError(f"not JSON serializable: {type(o)}")

    return json.dumps(row, default=default)


def replay(rows: list[dict], *, speed: float, dry_run: bool, stats: ReplayStats):
    # Dry-run only reads/sorts/validates -- there is nothing being published, so
    # pacing serves no purpose and would just make a validation pass slow.
    if dry_run:
        speed = 0
    producer = None if dry_run else make_producer()
    prev_ts = None
    consecutive_failures = 0

    def _on_failed(tick, exc):
        nonlocal consecutive_failures
        stats.rows_failed += 1
        consecutive_failures += 1
        log.error(
            "Delivery failed for symbol=%s ts_id=%s (%d consecutive): %s",
            tick.get("symbol"), tick.get("ts_id"), consecutive_failures, exc,
        )

    def _on_delivered(_tick, _record_metadata):
        nonlocal consecutive_failures
        consecutive_failures = 0

    try:
        for i, row in enumerate(rows, start=1):
            ts = _parse_ts(row)
            if speed > 0 and prev_ts is not None and ts is not None:
                gap_sec = (ts - prev_ts).total_seconds()
                if gap_sec > 0:
                    time.sleep(min(gap_sec / speed, MAX_GAP_SLEEP_SEC))
            prev_ts = ts if ts is not None else prev_ts

            if not dry_run:
                publish_tick(
                    producer, TOPIC_NAME, row, _json_dumps,
                    on_delivered=_on_delivered, on_failed=_on_failed,
                )
            stats.rows_published += 1

            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
                log.error(
                    "Aborting replay after %d consecutive delivery failures -- "
                    "check MSK_BOOTSTRAP_SERVERS, IAM permissions, and that the "
                    "'%s' topic exists before retrying.",
                    consecutive_failures, TOPIC_NAME,
                )
                sys.exit(1)

            if i % PROGRESS_EVERY == 0:
                log.info("...%d/%d rows replayed", i, len(rows))
    finally:
        if producer is not None:
            producer.flush(timeout=30)
            producer.close(timeout=10)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--days", default=None,
        help="Date or range as YYYY-MM-DD or YYYY-MM-DD:YYYY-MM-DD (UTC, matches the lake's dt= partitions). "
             "Default: last Mon-Fri relative to today.",
    )
    parser.add_argument(
        "--speed", type=float, default=DEFAULT_SPEED,
        help=f"Playback speed multiplier against original inter-trade gaps (default {DEFAULT_SPEED}x). "
             "0 = publish as fast as possible, no pacing. Ignored (treated as 0) under --dry-run, "
             "since nothing is actually being published.",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Read and sort the lake data and print what would be published, but don't connect to "
             "Kafka or pace the replay -- runs as fast as the S3 reads allow.",
    )
    args = parser.parse_args()

    start, end = _parse_day_range(args.days) if args.days else _default_last_week()
    log.info("Replaying %s through %s at %sx speed%s", start, end, args.speed, " (dry run)" if args.dry_run else "")

    s3 = boto3.client("s3", region_name=REGION)
    bucket = find_lake_bucket(s3)
    log.info("Using lake bucket: %s", bucket)

    stats = ReplayStats()
    rows = []
    for day in _daterange(start, end):
        rows.extend(load_day(s3, bucket, day, stats))

    if not rows:
        log.error("No rows found for %s..%s -- nothing to replay.", start, end)
        sys.exit(1)

    rows.sort(key=_sort_key)
    log.info("Loaded %d rows across %d symbols from the lake; sorted by original order", len(rows), len(stats.symbols))

    t0 = time.time()
    replay(rows, speed=args.speed, dry_run=args.dry_run, stats=stats)
    elapsed = time.time() - t0

    log.info(
        "Done: %d rows sent, %d confirmed failed, across %d symbols in %.1fs%s",
        stats.rows_published, stats.rows_failed, len(stats.symbols), elapsed,
        " (dry run, nothing published to Kafka)" if args.dry_run else f" -> topic '{TOPIC_NAME}'",
    )
    if stats.rows_failed:
        log.warning("%d rows failed delivery -- see error log lines above for which symbols/ts_ids", stats.rows_failed)


if __name__ == "__main__":
    main()
