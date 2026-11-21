"""ValuePortfolio: value the latest Fidelity snapshot with live Alpaca prices.

Runs on a schedule (every 15 min during market hours). For each account:
  1. newest snapshot from FidelityHoldings
  2. newest tick per symbol from MarketTicksV2
  3. price = Alpaca tick if it is <= STALE_MINUTES old, else the snapshot price
  4. one item written to PortfolioValuations (PK account_id, SK valued_at)

Only boto3 is used, which the Lambda runtime already includes.
Same logic as src/market_stream/portfolio_valuation.py (the local console version).
"""
import logging
import os
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key

log = logging.getLogger()
log.setLevel(logging.INFO)

REGION = os.environ.get("AWS_REGION", "us-east-1")
HOLDINGS_TABLE = os.environ.get("HOLDINGS_TABLE", "FidelityHoldings")
TICKS_TABLE = os.environ.get("TICKS_TABLE", "MarketTicksV2")
VALUATIONS_TABLE = os.environ.get("VALUATIONS_TABLE", "PortfolioValuations")
STALE_MINUTES = int(os.environ.get("STALE_MINUTES", "15"))

_ddb = boto3.resource("dynamodb", region_name=REGION)
holdings = _ddb.Table(HOLDINGS_TABLE)
ticks = _ddb.Table(TICKS_TABLE)
valuations = _ddb.Table(VALUATIONS_TABLE)


def _dec(v, default="0"):
    return Decimal(str(v)) if v not in (None, "") else Decimal(default)


def mask(number):
    s = str(number or "")
    return f"****{s[-4:]}" if len(s) >= 4 else "****"


def account_ids():
    ids, kwargs = set(), {"ProjectionExpression": "account_id"}
    while True:
        page = holdings.scan(**kwargs)
        ids.update(i["account_id"] for i in page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            return sorted(ids)
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def newest(table, key_name, key_value):
    items = table.query(
        KeyConditionExpression=Key(key_name).eq(key_value),
        ScanIndexForward=False,
        Limit=1,
    ).get("Items", [])
    return items[0] if items else None


def tick_age_minutes(tick, now):
    try:
        ts = datetime.fromisoformat(str(tick["timestamp"]).replace("Z", "+00:00"))
    except (KeyError, ValueError):
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (now - ts).total_seconds() / 60


def value_account(snapshot, now, tick_cache):
    positions, total_value, total_cost, live, stale = [], Decimal("0"), Decimal("0"), 0, 0
    for pos in snapshot.get("positions", []):
        symbol = pos["symbol"]
        units = _dec(pos.get("units"))
        snap_price = _dec(pos.get("price"))

        if symbol not in tick_cache:
            tick_cache[symbol] = newest(ticks, "symbol", symbol)
        tick = tick_cache[symbol]
        age = tick_age_minutes(tick, now) if tick else None

        if age is not None and age <= STALE_MINUTES:
            price, source = _dec(tick["price"]), "alpaca"
            live += 1
        else:
            price, source = snap_price, "fidelity"
            stale += 1

        value = units * price
        total_value += value
        row = {"symbol": symbol, "units": units, "price": price, "source": source, "value": value}
        if age is not None:
            row["tick_age_min"] = Decimal(str(round(age, 1)))
        if pos.get("cost_basis") is not None:
            cost = units * _dec(pos["cost_basis"])
            total_cost += cost
            row["pnl"] = value - cost
        positions.append(row)

    return positions, total_value, total_cost, live, stale


def lambda_handler(event, context):
    now = datetime.now(timezone.utc)
    valued_at = now.isoformat()
    tick_cache = {}
    results = []

    for account_id in account_ids():
        snap = newest(holdings, "account_id", account_id)
        if not snap:
            continue
        positions, total_value, total_cost, live, stale = value_account(snap, now, tick_cache)
        item = {
            "account_id": account_id,
            "valued_at": valued_at,
            "account_name": snap.get("account_name", "Unknown"),
            "account_number_masked": mask(snap.get("account_number")),
            "snapshot_time": snap.get("snapshot_time"),
            "total_value": total_value,
            "positions": positions,
            "live_prices": live,
            "fallback_prices": stale,
            "stale_minutes": STALE_MINUTES,
        }
        if total_cost:
            item["total_cost"] = total_cost
            item["total_pnl"] = total_value - total_cost
        valuations.put_item(Item=item)
        results.append((account_id, total_value, live, stale))

    grand = sum((r[1] for r in results), Decimal("0"))
    log.info("Valued %d accounts at %s: total %.2f (%d live, %d fallback prices)",
             len(results), valued_at, grand,
             sum(r[2] for r in results), sum(r[3] for r in results))
    return {
        "statusCode": 200,
        "body": f"Valued {len(results)} accounts at {valued_at}",
    }
