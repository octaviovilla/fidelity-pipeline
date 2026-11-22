"""ExportLake: copy one day of DynamoDB data to the S3 data lake (Phase 5a).

Writes gzipped JSON Lines, one file per dataset per day (overwritten on re-run):
  s3://<bucket>/curated/holdings/dt=YYYY-MM-DD/part-0000.json.gz
  s3://<bucket>/curated/market_ticks/dt=YYYY-MM-DD/part-0000.json.gz
  s3://<bucket>/curated/portfolio_valuations/dt=YYYY-MM-DD/part-0000.json.gz

holdings and portfolio_valuations are flattened to one row per position.
Account numbers are already masked (****1234) in DynamoDB.

Event:
  {}                                   -> yesterday (UTC)
  {"date": "2026-11-20"}               -> that day
  {"start": "2026-11-14", "end": "2026-11-20"} -> each day in the range
"""
import gzip
import io
import json
import logging
import os
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key

log = logging.getLogger()
log.setLevel(logging.INFO)

REGION = os.environ.get("AWS_REGION", "us-east-1")
BUCKET = os.environ["LAKE_BUCKET"]
SYMBOLS = [s for s in os.environ.get("SYMBOLS", "").split(",") if s]

_ddb = boto3.resource("dynamodb", region_name=REGION)
holdings = _ddb.Table(os.environ.get("HOLDINGS_TABLE", "FidelityHoldings"))
ticks = _ddb.Table(os.environ.get("TICKS_TABLE", "MarketTicksV2"))
valuations = _ddb.Table(os.environ.get("VALUATIONS_TABLE", "PortfolioValuations"))
s3 = boto3.client("s3", region_name=REGION)


def _num(v):
    if isinstance(v, Decimal):
        return float(v)
    return v


def _query_all(table, **kwargs):
    while True:
        page = table.query(**kwargs)
        yield from page.get("Items", [])
        if "LastEvaluatedKey" not in page:
            return
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def _account_ids():
    ids, kwargs = set(), {"ProjectionExpression": "account_id"}
    while True:
        page = holdings.scan(**kwargs)
        ids.update(i["account_id"] for i in page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            return sorted(ids)
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def _put(dataset, day, rows):
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        for r in rows:
            gz.write((json.dumps(r, default=_num, separators=(",", ":")) + "\n").encode())
    key = f"curated/{dataset}/dt={day}/part-0000.json.gz"
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue(),
                  ContentType="application/json", ContentEncoding="gzip")
    return key


def export_holdings(day, accounts):
    rows = []
    for acct in accounts:
        for snap in _query_all(holdings, KeyConditionExpression=Key("account_id").eq(acct)
                               & Key("snapshot_time").begins_with(day)):
            for p in snap.get("positions", []):
                units, price = _num(p.get("units")) or 0.0, _num(p.get("price")) or 0.0
                rows.append({
                    "snapshot_time": snap["snapshot_time"],
                    "account_id": acct,
                    "account_name": snap.get("account_name"),
                    "account_number": snap.get("account_number"),
                    "symbol": p.get("symbol"),
                    "description": p.get("description"),
                    "kind": p.get("kind"),
                    "units": units,
                    "price": price,
                    "cost_basis": _num(p.get("cost_basis")),
                    "market_value": units * price,
                })
    return rows


def export_ticks(day):
    rows = []
    for sym in SYMBOLS:
        for t in _query_all(ticks, KeyConditionExpression=Key("symbol").eq(sym)
                            & Key("ts_id").begins_with(day)):
            rows.append({
                "symbol": sym,
                "ts_id": t["ts_id"],
                "timestamp": t.get("timestamp"),
                "price": _num(t.get("price")),
                "size": _num(t.get("size")),
                "exchange": t.get("exchange"),
                "conditions": t.get("conditions"),
                "source": t.get("source", "stream"),
            })
    return rows


def export_valuations(day, accounts):
    rows = []
    for acct in accounts:
        for v in _query_all(valuations, KeyConditionExpression=Key("account_id").eq(acct)
                            & Key("valued_at").begins_with(day)):
            for p in v.get("positions", []):
                rows.append({
                    "valued_at": v["valued_at"],
                    "account_id": acct,
                    "account_name": v.get("account_name"),
                    "account_number": v.get("account_number_masked"),
                    "total_value": _num(v.get("total_value")),
                    "symbol": p.get("symbol"),
                    "units": _num(p.get("units")),
                    "price": _num(p.get("price")),
                    "source": p.get("source"),
                    "value": _num(p.get("value")),
                    "pnl": _num(p.get("pnl")),
                    "tick_age_min": _num(p.get("tick_age_min")),
                })
    return rows


def _days(event):
    if event.get("start") and event.get("end"):
        d, end = date.fromisoformat(event["start"]), date.fromisoformat(event["end"])
        while d <= end:
            yield d.isoformat()
            d += timedelta(days=1)
    elif event.get("date"):
        yield event["date"]
    else:
        yield (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()


def lambda_handler(event, context):
    event = event or {}
    accounts = _account_ids()
    summary = []
    for day in _days(event):
        counts = {}
        for name, rows in (("holdings", export_holdings(day, accounts)),
                           ("market_ticks", export_ticks(day)),
                           ("portfolio_valuations", export_valuations(day, accounts))):
            _put(name, day, rows)
            counts[name] = len(rows)
        log.info("Exported %s: %s", day, counts)
        summary.append({"dt": day, **counts})
    return {"statusCode": 200, "body": json.dumps(summary)}
