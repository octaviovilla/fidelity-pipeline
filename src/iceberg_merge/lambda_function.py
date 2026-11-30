"""Merge raw ticks into the Iceberg table, and maintain it (PLAN_KAFKA_EKS.md section 16).

Runs as the IcebergMerge Lambda, invoked by EventBridge Scheduler:

  {"action": "merge"}                     every 15 min in market hours: today and yesterday (UTC)
  {"action": "merge", "start_dt": "2026-11-24", "end_dt": "2026-11-24"}
                                          backfill specific days, e.g. after a replay
  {"action": "maintain"}                  nightly: OPTIMIZE (merge small files), then VACUUM

Everything runs as Athena SQL in workgroup fidelity-stream (engine version 3,
required for MERGE INTO).

Why insert-only: a trade never changes once it happens, so the merge only
inserts ticks the table doesn't have yet (matched on symbol + ts_id). That
makes it safe to re-run over the same files: re-reads after a consumer crash,
overlapping 15-minute windows and replays all become no-ops instead of
rewriting rows. Duplicates inside the raw files are removed first, because
MERGE fails if two source rows match the same table row.
"""
import logging
import os
import time
from datetime import datetime, timedelta, timezone

import boto3

log = logging.getLogger()
log.setLevel(logging.INFO)

WORKGROUP = os.environ["WORKGROUP"]
DATABASE = os.environ.get("DATABASE", "fidelity_stream")
RAW_TABLE = os.environ.get("RAW_TABLE", "raw_ticks")
ICEBERG_TABLE = os.environ.get("ICEBERG_TABLE", "market_ticks")
ICEBERG_LOCATION = os.environ["ICEBERG_LOCATION"]  # s3://<stream bucket>/iceberg/market_ticks/
POLL_SEC = 2

athena = boto3.client("athena")
glue = boto3.client("glue")

CREATE_SQL = f"""
CREATE TABLE {DATABASE}.{ICEBERG_TABLE} (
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
LOCATION '{ICEBERG_LOCATION}'
TBLPROPERTIES (
  'table_type' = 'ICEBERG',
  'format' = 'parquet',
  'write_compression' = 'zstd'
)
"""

# {start_dt} and {end_dt} are YYYY-MM-DD strings validated in handler().
MERGE_SQL = f"""
MERGE INTO {DATABASE}.{ICEBERG_TABLE} t
USING (
  SELECT symbol, ts_id, ts, price, size, exchange, conditions, source, ingested_at
  FROM (
    SELECT
      symbol,
      ts_id,
      CAST(from_iso8601_timestamp("timestamp") AS timestamp(6)) AS ts,
      CAST(price AS decimal(18,6)) AS price,
      CAST(size AS decimal(18,6)) AS size,
      exchange,
      conditions,
      source,
      CAST(from_iso8601_timestamp(ingested_at) AS timestamp(6)) AS ingested_at,
      row_number() OVER (PARTITION BY symbol, ts_id ORDER BY ingested_at DESC) AS rn
    FROM {DATABASE}.{RAW_TABLE}
    WHERE dt BETWEEN '{{start_dt}}' AND '{{end_dt}}'
      AND symbol IS NOT NULL AND ts_id IS NOT NULL
  )
  WHERE rn = 1
) s
ON t.symbol = s.symbol
   AND t.ts_id = s.ts_id
   AND t.ts >= TIMESTAMP '{{start_dt}} 00:00:00'
WHEN NOT MATCHED THEN INSERT
  (symbol, ts_id, ts, price, size, exchange, conditions, source, ingested_at)
VALUES
  (s.symbol, s.ts_id, s.ts, s.price, s.size, s.exchange, s.conditions, s.source, s.ingested_at)
"""

OPTIMIZE_SQL = f"OPTIMIZE {DATABASE}.{ICEBERG_TABLE} REWRITE DATA USING BIN_PACK"
VACUUM_SQL = f"VACUUM {DATABASE}.{ICEBERG_TABLE}"


def run(sql: str) -> dict:
    """Run one Athena query and wait for it. Raises if it doesn't succeed."""
    qid = athena.start_query_execution(QueryString=sql, WorkGroup=WORKGROUP)["QueryExecutionId"]
    while True:
        q = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = q["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(POLL_SEC)
    stats = q.get("Statistics", {})
    if state != "SUCCEEDED":
        reason = q["Status"].get("StateChangeReason", "")
        raise RuntimeError(f"Athena query {qid} {state}: {reason}")
    log.info("Query %s ok: %d bytes scanned, %d ms",
             qid, stats.get("DataScannedInBytes", 0), stats.get("TotalExecutionTimeInMillis", 0))
    return {"query_id": qid, "bytes_scanned": stats.get("DataScannedInBytes", 0)}


def ensure_table():
    """Create the Iceberg table on first run. Later runs only check it exists."""
    try:
        glue.get_table(DatabaseName=DATABASE, Name=ICEBERG_TABLE)
    except glue.exceptions.EntityNotFoundException:
        log.info("Creating Iceberg table %s.%s", DATABASE, ICEBERG_TABLE)
        run(CREATE_SQL)


def _day(value: str) -> str:
    """Accept only YYYY-MM-DD, since it's placed into SQL."""
    return datetime.strptime(value, "%Y-%m-%d").strftime("%Y-%m-%d")


def handler(event, _context):
    event = event or {}
    action = event.get("action", "merge")
    ensure_table()

    if action == "merge":
        today = datetime.now(timezone.utc).date()
        start_dt = _day(event.get("start_dt") or (today - timedelta(days=1)).isoformat())
        end_dt = _day(event.get("end_dt") or today.isoformat())
        if end_dt < start_dt:
            raise ValueError(f"end_dt {end_dt} is before start_dt {start_dt}")
        log.info("Merging raw ticks for %s to %s", start_dt, end_dt)
        result = run(MERGE_SQL.format(start_dt=start_dt, end_dt=end_dt))
        return {"action": "merge", "start_dt": start_dt, "end_dt": end_dt, **result}

    if action == "maintain":
        optimized = run(OPTIMIZE_SQL)
        vacuumed = run(VACUUM_SQL)
        return {"action": "maintain", "optimize": optimized, "vacuum": vacuumed}

    raise ValueError(f"unknown action {action!r}; use 'merge' or 'maintain'")
