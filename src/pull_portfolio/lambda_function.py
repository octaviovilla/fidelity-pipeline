import json
import logging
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

log = logging.getLogger()
log.setLevel(logging.INFO)

# Account kinds from list_all_user_accounts that can hold positions.
# Accounts with no `kind` (older response shape) are kept.
_POSITION_KINDS = {"investment", "brokerage"}


def to_decimal(val):
    if val is None or val == "":
        return None
    return Decimal(str(val))


def _as_dict(item):
    """SDK responses may be plain dicts or schema objects; normalise to dict access."""
    return item if isinstance(item, dict) else dict(item)


def list_accounts():
    """Return the user's position-holding accounts.

    Uses list_all_user_accounts (replacement for the deprecated
    list_user_accounts). It returns {"results": [...]} with a `kind` on each
    account; the old call returned a bare list. If the new call fails or
    returns nothing, fall back to the old one so snapshots keep working.
    """
    try:
        body = snaptrade.account_information.list_all_user_accounts().body
        results = body.get("results", []) if isinstance(body, dict) else list(body)
        accounts = []
        for raw in results:
            acct = _as_dict(raw)
            kind = str(acct.get("kind", "") or "").lower()
            if kind and kind not in _POSITION_KINDS:
                continue
            accounts.append(acct)
        if accounts:
            log.info("list_all_user_accounts returned %d position accounts (%d total)",
                     len(accounts), len(results))
            return accounts
        log.warning("list_all_user_accounts returned no position accounts; falling back")
    except Exception as e:  # noqa: BLE001
        log.warning("list_all_user_accounts failed (%s); falling back to list_user_accounts",
                    type(e).__name__)
    return [_as_dict(a) for a in snaptrade.account_information.list_user_accounts().body]


def lambda_handler(event, context):
    accounts = list_accounts()
    snapshot_time = datetime.now(timezone.utc).isoformat()
    saved_accounts = 0

    for acct in accounts:
        account_id = acct["id"]
        # list_all_user_accounts uses display_name / masked_account_number
        # (last 4 only); the old list_user_accounts used name / number (full).
        account_name = acct.get("display_name") or acct.get("name") or "Unknown"
        account_number = (acct.get("number")
                          or acct.get("masked_account_number") or "")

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
