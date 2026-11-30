"""Tests for validation.py: missing values, schema drift, bad types.

Run from the repo root:  python -m pytest src/ticks_consumer/tests
"""
import sys
from decimal import Decimal
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from validation import TTL_DAYS, validate  # noqa: E402

NOW = 1_800_000_000  # fixed clock for TTL checks

LIVE = {
    "symbol": "AAPL",
    "ts_id": "2026-11-23T14:30:00.123456+00:00#12345",
    "timestamp": "2026-11-23T14:30:00.123456+00:00",
    "price": 231.5,
    "size": 100,
    "ttl": NOW + 1000,
    "exchange": "V",
    "conditions": ["@", "I"],
}


# ---- valid input ----------------------------------------------------------

def test_live_trade_passes_unchanged():
    r = validate(LIVE, now=NOW)
    assert r.ok
    assert r.item["symbol"] == "AAPL"
    assert r.item["ts_id"] == LIVE["ts_id"]
    assert r.item["price"] == Decimal("231.5")
    assert r.item["conditions"] == ["@", "I"]


def test_prices_become_decimal_for_dynamodb():
    r = validate(LIVE, now=NOW)
    assert isinstance(r.item["price"], Decimal)
    assert isinstance(r.item["size"], Decimal)


def test_replay_source_tag_is_kept():
    r = validate({**LIVE, "source": "replay"}, now=NOW)
    assert r.item["source"] == "replay"


# ---- missing values -------------------------------------------------------

@pytest.mark.parametrize("field", ["symbol", "timestamp", "price", "size"])
def test_missing_required_field_is_rejected(field):
    rec = {k: v for k, v in LIVE.items() if k != field}
    r = validate(rec, now=NOW)
    assert not r.ok
    assert field in r.error


@pytest.mark.parametrize("value", [None, ""])
def test_empty_required_field_is_rejected(value):
    r = validate({**LIVE, "price": value}, now=NOW)
    assert not r.ok and "price" in r.error


def test_missing_optional_fields_are_fine():
    rec = {k: v for k, v in LIVE.items() if k not in ("exchange", "conditions")}
    r = validate(rec, now=NOW)
    assert r.ok
    assert "exchange" not in r.item and "conditions" not in r.item


def test_missing_ts_id_is_rebuilt_like_the_producer():
    rec = {k: v for k, v in LIVE.items() if k != "ts_id"}
    r = validate({**rec, "trade_id": 777}, now=NOW)
    assert r.item["ts_id"] == f"{r.item['timestamp']}#777"


def test_missing_ts_id_and_trade_id_falls_back_to_price_size():
    rec = {k: v for k, v in LIVE.items() if k != "ts_id"}
    r = validate(rec, now=NOW)
    assert r.item["ts_id"].endswith("#231.5-100")


def test_missing_or_expired_ttl_is_reset_to_90_days():
    for ttl in (None, "", NOW - 1, "garbage"):
        r = validate({**LIVE, "ttl": ttl}, now=NOW)
        assert r.item["ttl"] == NOW + TTL_DAYS * 86400


# ---- different input schemas ----------------------------------------------

def test_aliased_field_names_are_mapped():
    r = validate({"ticker": "msft", "t": "2026-11-23T15:00:00Z", "p": "410.10", "qty": "5"}, now=NOW)
    assert r.ok
    assert r.item["symbol"] == "MSFT"
    assert r.item["price"] == Decimal("410.10")


def test_real_field_wins_over_alias():
    r = validate({**LIVE, "sym": "WRONG"}, now=NOW)
    assert r.item["symbol"] == "AAPL"


def test_epoch_seconds_and_millis_timestamps():
    s = validate({**LIVE, "timestamp": 1_795_000_000}, now=NOW)
    ms = validate({**LIVE, "timestamp": 1_795_000_000_000}, now=NOW)
    assert s.ok and ms.ok
    assert s.item["timestamp"] == ms.item["timestamp"]


def test_naive_timestamp_is_treated_as_utc():
    r = validate({**LIVE, "timestamp": "2026-11-23T14:30:00"}, now=NOW)
    assert r.item["timestamp"].endswith("+00:00")


def test_single_condition_string_becomes_list():
    r = validate({**LIVE, "conditions": "@"}, now=NOW)
    assert r.item["conditions"] == ["@"]


def test_unknown_fields_are_reported_but_not_written():
    r = validate({**LIVE, "new_alpaca_field": 1}, now=NOW)
    assert r.ok
    assert r.unknown_fields == ("new_alpaca_field",)
    assert "new_alpaca_field" not in r.item


# ---- bad types and values -------------------------------------------------

@pytest.mark.parametrize("price", ["abc", "NaN", "Infinity", True, -1, 0])
def test_bad_price_is_rejected(price):
    r = validate({**LIVE, "price": price}, now=NOW)
    assert not r.ok and "price" in r.error


def test_bad_timestamp_is_rejected():
    r = validate({**LIVE, "timestamp": "not a date"}, now=NOW)
    assert not r.ok


def test_bad_symbol_is_rejected():
    r = validate({**LIVE, "symbol": "DROP TABLE"}, now=NOW)
    assert not r.ok and "symbol" in r.error


@pytest.mark.parametrize("raw", [None, [], "AAPL", 42])
def test_non_object_records_are_rejected_not_raised(raw):
    r = validate(raw, now=NOW)
    assert not r.ok
