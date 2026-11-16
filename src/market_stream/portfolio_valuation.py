from decimal import Decimal
import boto3
from boto3.dynamodb.conditions import Key

dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
ticks_table = dynamodb.Table("MarketTicks")
holdings_table = dynamodb.Table("FidelityHoldings")


def get_latest_snapshots():
    """Fetch the most recent snapshot per Fidelity account."""
    response = holdings_table.scan()
    items = response.get("Items", [])

    # Group by account_id and keep only the latest snapshot_time
    latest_by_account = {}
    for item in items:
        acct_id = item["account_id"]
        if (
            acct_id not in latest_by_account
            or item["snapshot_time"] > latest_by_account[acct_id]["snapshot_time"]
        ):
            latest_by_account[acct_id] = item

    return list(latest_by_account.values())


def get_latest_tick(symbol):
    """Fetch the single most recent real-time price from MarketTicks."""
    response = ticks_table.query(
        KeyConditionExpression=Key("symbol").eq(symbol),
        ScanIndexForward=False,  # Descending order by timestamp
        Limit=1,
    )
    items = response.get("Items", [])
    return items[0] if items else None


def main():
    snapshots = get_latest_snapshots()
    if not snapshots:
        print("No snapshots found in FidelityHoldings.")
        return

    grand_total_value = Decimal("0")
    grand_total_cost = Decimal("0")

    print("\n" + "=" * 82)
    print(f"{'ACCOUNT / TICKER':<24} {'SHARES':>10} {'PRICE':>11} {'SOURCE':<10} {'VALUE':>12} {'P&L':>10}")
    print("=" * 82)

    for acct in snapshots:
        acct_name = f"{acct.get('account_name')} ({acct.get('account_number')})"
        print(f"\n{acct_name}")
        acct_value = Decimal("0")

        for pos in acct.get("positions", []):
            symbol = pos["symbol"]
            units = Decimal(str(pos.get("units", 0)))
            snap_price = Decimal(str(pos.get("price", 0)))
            cost_basis = pos.get("cost_basis")

            # Check MarketTicks for a live Alpaca price
            live_tick = get_latest_tick(symbol)
            if live_tick:
                current_price = Decimal(str(live_tick["price"]))
                source = "Alpaca"
            else:
                current_price = snap_price
                source = "Fidelity"

            position_value = units * current_price
            acct_value += position_value
            grand_total_value += position_value

            # Calculate unrealized P&L if cost_basis is available
            if cost_basis is not None:
                cost_per_share = Decimal(str(cost_basis))
                total_cost = units * cost_per_share
                grand_total_cost += total_cost
                pnl = position_value - total_cost
                pnl_str = f"{pnl:+,.2f}"
            else:
                pnl_str = "N/A"

            print(
                f"  {symbol:<22} {units:>10.3f} ${current_price:>10,.2f} {source:<10} ${position_value:>11,.2f} {pnl_str:>10}"
            )

        print(f"  {'Account Subtotal:':<56} ${acct_value:>11,.2f}")

    print("\n" + "=" * 82)
    print(f"{'TOTAL PORTFOLIO VALUE:':<58} ${grand_total_value:>11,.2f}")
    print("=" * 82 + "\n")


if __name__ == "__main__":
    main()

