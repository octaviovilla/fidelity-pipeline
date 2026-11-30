"""Validate and normalize one market tick read from the market-ticks topic.

This is the Python transformation/validation step of PLAN_KAFKA_EKS.md
Phase 3. It accepts the two input shapes that reach the topic:

  - live trades from stream_alpaca.py (Phase 2): symbol, ts_id, timestamp,
    price, size, ttl, and sometimes exchange/conditions
  - replayed rows from the S3 lake (scripts/replay_market_ticks.py), which
    carry the same fields plus "source": "replay", and may be older exports
    with missing optional fields or numbers stored as strings

and returns either a clean DynamoDB item for MarketTicksV2 or a reason the
record was rejected. It never raises on bad data: a bad record should go to
the dead-letter path, not crash the pod.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

TTL_DAYS = 90  # matches MarketTicksV2's TTL (stream_alpaca.py TICKS_TTL_DAYS)

# Older or alternate field names seen in other exports, mapped to ours.
# Schema drift is handled by renaming known aliases, not by guessing.
FIELD_ALIASES = {
    "sym": "symbol",
    "ticker": "symbol",
    "t": "timestamp",
    "ts": "timestamp",
    "p": "price",
    "s": "size",
    "qty": "size",
    "x": "exchange",
    "c": "conditions",
}

REQUIRED_FIELDS = ("symbol", "timestamp", "price", "size")
KNOWN_FIELDS = {
    "symbol", "ts_id", "timestamp", "price", "size", "ttl",
    "exchange", "conditions", "source", "trade_id",
}


@dataclass
class Result:
    """Outcome of validating one record."""
    item: dict | None = None          # clean DynamoDB item, when valid
    error: str | None = None          # why it was rejected, when invalid
    unknown_fields: tuple = ()        # fields we didn't recognize (kept out of the item, logged)

    @property
    def ok(self) -> bool:
        return self.item is not None


def _to_decimal(value: Any, field: str) -> Decimal:
    """Coerce int/float/numeric string to Decimal (DynamoDB doesn't accept floats)."""
    if isinstance(value, bool):  # bool is an int subclass; reject it explicitly
        raise ValueError(f"{field} is a boolean")
    try:
        d = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        raise ValueError(f"{field} is not a number: {value!r}") from None
    if not d.is_finite():
        raise ValueError(f"{field} is not finite: {value!r}")
    return d


def _parse_timestamp(value: Any) -> datetime:
    """Accept ISO 8601 strings (with Z or offset) or epoch seconds/milliseconds."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = value / 1000 if value > 1e11 else value  # ms vs s
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    if isinstance(value, str) and value.strip():
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    raise ValueError(f"timestamp is missing or unparseable: {value!r}")


def validate(raw: Any, *, now: float | None = None) -> Result:
    """Validate one decoded JSON record. Never raises on bad input."""
    if not isinstance(raw, dict):
        return Result(error=f"record is not a JSON object: {type(raw).__name__}")

    # 1. Schema drift: rename known aliases. If both the alias and the real
    #    name are present, keep the real one.
    record = {}
    for key, value in raw.items():
        name = FIELD_ALIASES.get(key, key)
        if name not in record or key == name:
            record[name] = value

    unknown = tuple(sorted(set(record) - KNOWN_FIELDS))

    # 2. Missing values: required fields must be present and non-empty.
    missing = [f for f in REQUIRED_FIELDS if record.get(f) in (None, "")]
    if missing:
        return Result(error=f"missing required field(s): {', '.join(missing)}", unknown_fields=unknown)

    # 3. Types and ranges.
    try:
        symbol = str(record["symbol"]).strip().upper()
        if not symbol or not symbol.replace(".", "").isalnum():
            raise ValueError(f"symbol is not a ticker: {record['symbol']!r}")
        ts = _parse_timestamp(record["timestamp"])
        price = _to_decimal(record["price"], "price")
        size = _to_decimal(record["size"], "size")
        if price <= 0:
            raise ValueError(f"price must be positive: {price}")
        if size <= 0:
            raise ValueError(f"size must be positive: {size}")
    except ValueError as e:
        return Result(error=str(e), unknown_fields=unknown)

    iso_ts = ts.isoformat()

    # 4. Key: keep the producer's ts_id when it's there; otherwise rebuild it
    #    the same way stream_alpaca.py does (<timestamp>#<trade id or price-size>).
    ts_id = record.get("ts_id")
    if not ts_id:
        suffix = record.get("trade_id") or f"{price}-{size}"
        ts_id = f"{iso_ts}#{suffix}"

    # 5. TTL: keep it if valid, otherwise 90 days from now.
    now = time.time() if now is None else now
    try:
        ttl = int(record["ttl"]) if record.get("ttl") not in (None, "") else None
    except (TypeError, ValueError):
        ttl = None
    if ttl is None or ttl <= now:
        ttl = int(now) + TTL_DAYS * 86400

    item = {
        "symbol": symbol,
        "ts_id": str(ts_id),
        "timestamp": iso_ts,
        "price": price,
        "size": size,
        "ttl": ttl,
    }

    # 6. Optional fields: include only when present and meaningful.
    exchange = record.get("exchange")
    if exchange not in (None, ""):
        item["exchange"] = str(exchange)
    conditions = record.get("conditions")
    if isinstance(conditions, str) and conditions:
        conditions = [conditions]
    if isinstance(conditions, list) and conditions:
        item["conditions"] = [str(c) for c in conditions if c not in (None, "")]
        if not item["conditions"]:
            del item["conditions"]
    if record.get("source"):
        item["source"] = str(record["source"])  # e.g. "replay"; keeps replayed rows identifiable

    return Result(item=item, unknown_fields=unknown)
