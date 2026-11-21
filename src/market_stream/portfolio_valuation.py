"""Value the latest Fidelity snapshot with live Alpaca prices.

Reads:
  FidelityHoldings  latest snapshot per account (query, not a full scan)
  MarketTicksV2     newest tick per symbol (SK ts_id = "<ISO timestamp>#<trade id>",
                    so sorting descending on ts_id gives the newest trade)

Changes vs. the original (2026-11-20):
  - Reads MarketTicksV2 instead of MarketTicks (override with TICKS_TABLE).
  - Finds account IDs with a paginated, projected scan, then queries each
    account's newest snapshot, so it keeps working as the table grows past 1 MB.
  - Flags prices older than STALE_MINUTES and falls back to the Fidelity
    snapshot price for them.
  - Masks account numbers to the last 4 digits.
"""
import os
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Key

REGION = os.environ.get("AWS_REGION", "us-east-1")
TICKS_TABLE = os.environ.get("TICKS_TABLE", "MarketTicksV2")
HOLDINGS_TABLE = os.environ.get("HOLDINGS_TABLE", "FidelityHoldings")
STALE_MINUTES = int(os.environ.get("STALE_MINUTES", "15"))

dynamodb = boto3.resource("dynamodb", region_name=REGION)
ticks_table = dynamodb.Table(TICKS_TABLE)
holdings_table = dynamodb.Table(HOLDINGS_TABLE)


def mask(number):
    s = str(number or "")
    return f"****{s[-4:]}" if len(s) >= 4 else "****"


def account_ids():
    """Distinct account IDs, paginating through the whole table."""
    ids, kwargs = set(), {"ProjectionExpression": "account_id"}
    while True:
        page = holdings_table.scan(**kwargs)
        ids.update(item["account_id"] for item in page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            return sorted(ids)
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def latest_snapshot(account_id):
    resp = holdings_table.query(
        KeyConditionExpression=Key("account_id").eq(account_id),
        ScanIndexForward=False,
        Limit=1,
    )
    items = resp.get("Items", [])
    return items[0] if items else None


def latest_tick(symbol):
    resp = ticks_table.query(
        KeyConditionExpression=Key("symbol").eq(symbol),
        ScanIndexForward=False,
        Limit=1,
    )
    items = resp.get("Items", [])
    return items[0] if items else None


def tick_age_minutes(tick):
    try:
        ts = datetime.fromisoformat(str(tick["timestamp"]).replace("Z", "+00:00"))
    except (KeyError, ValueError):
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - ts).total_seconds() / 60


def main():
    snapshots = [s for s in (latest_snapshot(a) for a in account_ids()) if s]
    if not snapshots:
        print("No snapshots found in FidelityHoldings.")
        return

    grand_total = Decimal("0")
    print("\n" + "=" * 92)
    print(f"{'ACCOUNT / TICKER':<24} {'SHARES':>10} {'PRICE':>11} {'SOURCE':<16} {'VALUE':>12} {'P&L':>12}")
    print("=" * 92)

    for acct in snapshots:
        print(f"\n{acct.get('account_name')} ({mask(acct.get('account_number'))})  "
              f"snapshot {acct.get('snapshot_time')}")
        acct_value = Decimal("0")

        for pos in acct.get("positions", []):
            symbol = pos["symbol"]
            units = Decimal(str(pos.get("units", 0)))
            snap_price = Decimal(str(pos.get("price", 0)))

            tick = latest_tick(symbol)
            age = tick_age_minutes(tick) if tick else None
            if tick and age is not None and age <= STALE_MINUTES:
                price, source = Decimal(str(tick["price"])), "Alpaca"
            elif tick and age is not None:
                price, source = snap_price, f"Fidelity (Alpaca {age / 60:.0f}h old)"
            else:
                price, source = snap_price, "Fidelity"

            value = units * price
            acct_value += value
            cost = pos.get("cost_basis")
            pnl = f"{value - units * Decimal(str(cost)):+,.2f}" if cost is not None else "N/A"
            print(f"  {symbol:<22} {units:>10.3f} ${price:>10,.2f} {source:<16} ${value:>11,.2f} {pnl:>12}")

        grand_total += acct_value
        print(f"  {'Account subtotal:':<64} ${acct_value:>11,.2f}")

    print("\n" + "=" * 92)
    print(f"{'TOTAL PORTFOLIO VALUE:':<66} ${grand_total:>11,.2f}")
    print(f"Prices older than {STALE_MINUTES} min use the Fidelity snapshot price. Ticks from {TICKS_TABLE}.")
    print("=" * 92 + "\n")


if __name__ == "__main__":
    main()
