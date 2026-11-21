#!/usr/bin/env python3
"""Copy legacy MarketTicks rows into MarketTicksV2 (PLAN.md §17.5 step 4).

Each legacy row  {symbol, timestamp, price, size}
becomes          {symbol, ts_id="<timestamp>#legacy", timestamp, price, size,
                  ttl=<timestamp + 90 days>, source="legacy"}

Only rows from BEFORE the dual-write cutover are copied. Rows after it were
already written to V2 by the new stream code (with real trade IDs), so copying
them again would create duplicates.

Safe to re-run: the same legacy row always gets the same key, so a second run
just overwrites with identical data.

Usage (from the repo root, with your own AWS login, not on the server):
    python3 scripts/backfill_marketticks_v2.py              # dry run: counts only
    python3 scripts/backfill_marketticks_v2.py --write      # actually write
"""
import argparse
import sys
import time
from datetime import datetime, timedelta, timezone

import boto3

REGION = "us-east-1"
SOURCE = "MarketTicks"
TARGET = "MarketTicksV2"
# The new stream code started 2026-11-17 ~10:03 PM PT (06:03 UTC Nov 18), after
# market close, so every legacy row before this instant predates dual-writes.
DEFAULT_CUTOFF = "2026-11-18T06:00:00+00:00"
TTL_DAYS = 90
SEGMENTS = 4


def parse_ts(ts):
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true", help="write to MarketTicksV2 (default: dry run)")
    ap.add_argument("--cutoff", default=DEFAULT_CUTOFF, help="copy only rows before this ISO time")
    args = ap.parse_args()

    cutoff = parse_ts(args.cutoff)
    if cutoff is None:
        sys.exit(f"Bad --cutoff: {args.cutoff}")

    ddb = boto3.resource("dynamodb", region_name=REGION)
    src = ddb.Table(SOURCE)
    dst = ddb.Table(TARGET)
    now = int(time.time())

    scanned = copied = skipped_after = skipped_bad = expired = 0
    by_symbol = {}
    started = time.time()

    writer = dst.batch_writer(overwrite_by_pkeys=["symbol", "ts_id"]) if args.write else None
    try:
        for seg in range(SEGMENTS):
            kwargs = {"Segment": seg, "TotalSegments": SEGMENTS}
            while True:
                page = src.scan(**kwargs)
                for item in page.get("Items", []):
                    scanned += 1
                    ts = item.get("timestamp")
                    dt = parse_ts(ts) if isinstance(ts, str) else None
                    if dt is None or "symbol" not in item:
                        skipped_bad += 1
                        continue
                    if dt >= cutoff:
                        skipped_after += 1
                        continue
                    ttl = int((dt + timedelta(days=TTL_DAYS)).timestamp())
                    if ttl <= now:
                        expired += 1  # would be deleted by TTL straight away
                        continue
                    new_item = {
                        "symbol": item["symbol"],
                        "ts_id": f"{ts}#legacy",
                        "timestamp": ts,
                        "price": item.get("price"),
                        "size": item.get("size"),
                        "ttl": ttl,
                        "source": "legacy",
                    }
                    new_item = {k: v for k, v in new_item.items() if v is not None}
                    if writer:
                        writer.put_item(Item=new_item)
                    copied += 1
                    by_symbol[item["symbol"]] = by_symbol.get(item["symbol"], 0) + 1
                if scanned and scanned % 20000 < len(page.get("Items", [])):
                    print(f"  ...scanned {scanned:,}, {'copied' if writer else 'would copy'} {copied:,}")
                if "LastEvaluatedKey" not in page:
                    break
                kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    finally:
        if writer:
            writer.__exit__(None, None, None)

    mode = "WROTE" if args.write else "DRY RUN (nothing written)"
    print(f"\n{mode}  in {time.time() - started:.0f}s")
    print(f"  scanned          {scanned:,}")
    print(f"  {'copied' if args.write else 'would copy':<16} {copied:,}")
    print(f"  after cutoff     {skipped_after:,}  (already in V2 from the new stream)")
    print(f"  bad/no timestamp {skipped_bad:,}")
    print(f"  already expired  {expired:,}")
    print("  top symbols:", ", ".join(f"{s} {n:,}" for s, n in sorted(by_symbol.items(), key=lambda x: -x[1])[:8]))


if __name__ == "__main__":
    main()
