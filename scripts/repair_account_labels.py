#!/usr/bin/env python3
"""Repair account labels lost after the 3e change (2026-11-17 to 2026-11-21).

Snapshots written by list_all_user_accounts before the field-name fix have
account_name "Unknown" and an empty account_number. For each account, this copies
the name from the account's last good snapshot, and sets the number to the
masked form (****1234), matching what SnapTrade's new method returns.

Also fixes PortfolioValuations rows written with "Unknown".

Only rows that are missing labels are touched. Safe to re-run.

Usage (inside the repo .venv, with your own AWS login):
    python scripts/repair_account_labels.py           # dry run: shows what would change
    python scripts/repair_account_labels.py --write   # apply
    python scripts/repair_account_labels.py --mask-all          # dry run: also mask full
    python scripts/repair_account_labels.py --mask-all --write  #   numbers in older snapshots
"""
import argparse

import boto3
from boto3.dynamodb.conditions import Key

REGION = "us-east-1"
ddb = boto3.resource("dynamodb", region_name=REGION)
holdings = ddb.Table("FidelityHoldings")
valuations = ddb.Table("PortfolioValuations")


def mask(number):
    s = str(number or "")
    if s.startswith("*"):
        return s
    return f"****{s[-4:]}" if len(s) >= 4 else ""


def is_missing(item, name_key="account_name"):
    return item.get(name_key) in (None, "", "Unknown")


def all_items(table, account_id, projection=None):
    kwargs = {"KeyConditionExpression": Key("account_id").eq(account_id)}
    if projection:
        kwargs["ProjectionExpression"] = projection
    while True:
        page = table.query(**kwargs)
        yield from page.get("Items", [])
        if "LastEvaluatedKey" not in page:
            return
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def account_ids():
    ids, kwargs = set(), {"ProjectionExpression": "account_id"}
    while True:
        page = holdings.scan(**kwargs)
        ids.update(i["account_id"] for i in page.get("Items", []))
        if "LastEvaluatedKey" not in page:
            return sorted(ids)
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--mask-all", action="store_true",
                    help="also replace full account numbers in any snapshot with ****1234")
    args = ap.parse_args()

    fixed_h = fixed_v = masked = 0
    for acct in account_ids():
        rows = list(all_items(holdings, acct,
                              "account_id, snapshot_time, account_name, account_number"))
        good = [r for r in rows if not is_missing(r) and r.get("account_number")]
        if not good:
            print(f"{acct}: no good snapshot to copy from, skipped")
            continue
        src = max(good, key=lambda r: r["snapshot_time"])
        name, number = src["account_name"], mask(src["account_number"])

        bad_h = [r for r in rows if is_missing(r) or not r.get("account_number")]
        bad_v = [r for r in all_items(valuations, acct,
                                      "account_id, valued_at, account_name, account_number_masked")
                 if is_missing(r) or r.get("account_number_masked") in (None, "", "****")]
        bad_ids = {r["snapshot_time"] for r in bad_h}
        full = [r for r in rows
                if args.mask_all and r["snapshot_time"] not in bad_ids
                and r.get("account_number") and not str(r["account_number"]).startswith("*")]
        print(f"{name} {number}: {len(bad_h)} snapshots, {len(bad_v)} valuations to fix"
              + (f", {len(full)} full numbers to mask" if args.mask_all else ""))

        if args.write:
            for r in bad_h:
                holdings.update_item(
                    Key={"account_id": acct, "snapshot_time": r["snapshot_time"]},
                    UpdateExpression="SET account_name = :n, account_number = :m",
                    ExpressionAttributeValues={":n": name, ":m": number},
                )
            for r in bad_v:
                valuations.update_item(
                    Key={"account_id": acct, "valued_at": r["valued_at"]},
                    UpdateExpression="SET account_name = :n, account_number_masked = :m",
                    ExpressionAttributeValues={":n": name, ":m": number},
                )
            for r in full:
                holdings.update_item(
                    Key={"account_id": acct, "snapshot_time": r["snapshot_time"]},
                    UpdateExpression="SET account_number = :m",
                    ConditionExpression="account_number = :old",
                    ExpressionAttributeValues={":m": mask(r["account_number"]),
                                               ":old": r["account_number"]},
                )
        fixed_h += len(bad_h)
        fixed_v += len(bad_v)
        masked += len(full)

    verb = "Fixed" if args.write else "Would fix (dry run)"
    print(f"\n{verb}: {fixed_h} snapshots, {fixed_v} valuations"
          + (f", {masked} full numbers masked" if args.mask_all else ""))


if __name__ == "__main__":
    main()
