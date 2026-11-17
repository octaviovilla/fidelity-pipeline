import json
import os
from datetime import datetime, timezone
from decimal import Decimal
import boto3
from snaptrade_client import SnapTrade, SnapTradeAuth

# ---------------------------------------------------------------------------
# Credentials — loaded from Secrets Manager at cold start and cached.
# The only env var needed is SNAPTRADE_SECRET_ID (defaults shown below).
# ---------------------------------------------------------------------------
_secrets_client = boto3.client("secretsmanager", region_name="us-east-1")
_SECRET_ID = os.environ.get("SNAPTRADE_SECRET_ID", "fidelity-pipeline/snaptrade")

def _load_snaptrade_creds():
    resp = _secrets_client.get_secret_value(SecretId=_SECRET_ID)
    return json.loads(resp["SecretString"])

_creds = _load_snaptrade_creds()

# ---------------------------------------------------------------------------
# SnapTrade client — module-level so it is reused across warm invocations.
# ---------------------------------------------------------------------------
dynamodb = boto3.resource("dynamodb", region_name="us-east-1")
table = dynamodb.Table("FidelityHoldings")

snaptrade = SnapTrade(
    auth=SnapTradeAuth.personal_api_key(
        client_id=_creds["SNAPTRADE_CLIENT_ID"],
        consumer_key=_creds["SNAPTRADE_CONSUMER_KEY"],
    )
)


def to_decimal(val):
    if val is None or val == "":
        return None
    return Decimal(str(val))


def lambda_handler(event, context):
    accounts = snaptrade.account_information.list_user_accounts().body
    snapshot_time = datetime.now(timezone.utc).isoformat()
    saved_accounts = 0

    for acct in accounts:
        account_id = acct["id"]
        account_name = acct.get("name", "Unknown")
        account_number = acct.get("number", "")

        data = snaptrade.account_information.get_all_account_positions(
            account_id=account_id
        ).body

        raw_positions = data.get("results", [])
        clean_positions = []

        for p in raw_positions:
            inst = p.get("instrument", {})
            item = {
                "symbol": inst.get("symbol", "UNKNOWN"),
                "description": inst.get("description", ""),
                "kind": inst.get("kind", "other"),
                "units": to_decimal(p.get("units")) or Decimal("0"),
                "price": to_decimal(p.get("price")) or Decimal("0"),
            }
            if p.get("cost_basis") is not None:
                item["cost_basis"] = to_decimal(p.get("cost_basis"))
            clean_positions.append(item)

        table.put_item(
            Item={
                "account_id": account_id,
                "snapshot_time": snapshot_time,
                "account_name": account_name,
                "account_number": account_number,
                "positions": clean_positions,
            }
        )
        saved_accounts += 1

    return {
        "statusCode": 200,
        "body": f"Saved snapshots for {saved_accounts} accounts at {snapshot_time}",
    }
