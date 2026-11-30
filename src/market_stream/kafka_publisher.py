"""Shared MSK IAM-auth Kafka publisher for fidelity-pipeline.

Used by both the live producer (src/market_stream/stream_alpaca.py, Phase 2)
and the historical replay script (scripts/replay_market_ticks.py, Phase 1b),
so the SASL/IAM signer setup is written and tested once, not twice.

Auth: IAM auth via aws-msk-iam-sasl-signer-python. No static Kafka credentials
anywhere -- the calling process's IAM role/credentials (task role on Fargate,
local AWS CLI credentials when run by hand) are what's authorized to connect.

Requires: kafka-python, aws-msk-iam-sasl-signer-python (see requirements.txt).
"""
import logging
import os

log = logging.getLogger("kafka_publisher")

REGION = os.environ.get("AWS_REGION", "us-east-1")
BOOTSTRAP_SERVERS = os.environ.get("MSK_BOOTSTRAP_SERVERS", "")  # set once FidelityKafkaStack exists
TOPIC_NAME = os.environ.get("MARKET_TICKS_TOPIC", "market-ticks")


class MSKTokenProvider:
    """Token provider for kafka-python's sasl_oauth_token_provider.

    kafka-python expects an object with a token() method, not a function.
    Each call signs a fresh short-lived token with the caller's current AWS
    credentials (task role, pod role, or local CLI credentials).
    """

    def token(self) -> str:
        from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

        token, _expiry_ms = MSKAuthTokenProvider.generate_auth_token(REGION)
        return token


def make_producer(bootstrap_servers: str = None, **overrides):
    """Build a kafka-python KafkaProducer authenticated via MSK IAM auth.

    Keyed by `symbol` by the caller (see publish_tick) so a given symbol's
    ticks always land on the same partition -- required for a consumer group
    to process a symbol's ticks in order.

    `overrides` are passed straight to KafkaProducer, e.g. max_block_ms for
    a caller that must never be blocked for long (the live stream).
    """
    from kafka import KafkaProducer

    servers = bootstrap_servers or BOOTSTRAP_SERVERS
    if not servers:
        raise RuntimeError(
            "MSK_BOOTSTRAP_SERVERS is not set. Set it once FidelityKafkaStack "
            "is deployed (Phase 1) -- see `aws kafka get-bootstrap-brokers`."
        )
    settings = dict(
        bootstrap_servers=servers.split(","),
        security_protocol="SASL_SSL",
        sasl_mechanism="OAUTHBEARER",
        sasl_oauth_token_provider=MSKTokenProvider(),
        key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
        value_serializer=lambda v: v if isinstance(v, bytes) else v.encode("utf-8"),
        # Wait for every in-sync copy before a send counts as delivered. With
        # the default (acks=1) a broker failing right after acknowledging can
        # lose the message. The topic has 3 copies, one per broker.
        acks="all",
        retries=5,
        linger_ms=50,  # small batching window; replay already paces sends itself
    )
    # Callers can override any setting, e.g. max_block_ms and
    # max_in_flight_requests_per_connection for the live stream.
    settings.update(overrides)
    return KafkaProducer(**settings)


class DeliveryError(Exception):
    """Raised by publish_tick when a send is confirmed failed (not just slow)."""


def publish_tick(
    producer,
    topic: str,
    tick: dict,
    json_dumps,
    *,
    on_delivered=None,
    on_failed=None,
    sync_timeout: float = None,
) -> None:
    """Publish one tick dict, keyed by symbol, to the given topic.

    `send()` on its own is fire-and-forget: it buffers the record and returns
    a future immediately, so a broker-side rejection (e.g. auth failure,
    unknown topic, message-too-large) would otherwise pass silently. This
    attaches callbacks so failures are observable instead of silent:

      - `on_failed(tick, exception)`, if given, runs when the broker/client
        reports the send failed. Default (no callback given): log the
        failure at ERROR with the symbol/ts_id, so a failure is never silent
        even if the caller doesn't pass one.
      - `on_delivered(tick, record_metadata)`, if given, runs on confirmed
        delivery (partition + offset known). Optional -- most callers don't
        need per-message delivery confirmation.
      - `sync_timeout`, if given, blocks until this one send's future
        resolves (success or raise DeliveryError) instead of returning
        immediately. Useful for a low-throughput caller (e.g. the replay
        script) that would rather fail fast than discover a problem only at
        the end of a long batch; NOT recommended for the live producer's hot
        path (stream_alpaca.py), which should stay async to avoid blocking
        the websocket/flush thread on broker round-trips.

    `json_dumps` is passed in (rather than imported here) so callers can use
    their own Decimal-safe encoder (see replay_market_ticks.py).
    """
    symbol = tick.get("symbol")
    if not symbol:
        raise ValueError(f"tick missing required 'symbol' field: {tick!r}")

    def _on_success(record_metadata):
        if on_delivered is not None:
            on_delivered(tick, record_metadata)

    def _on_error(exc):
        if on_failed is not None:
            on_failed(tick, exc)
        else:
            log.error(
                "Delivery failed for symbol=%s ts_id=%s: %s",
                symbol, tick.get("ts_id"), exc,
            )

    future = producer.send(topic, key=symbol, value=json_dumps(tick))
    future.add_callback(_on_success).add_errback(_on_error)

    if sync_timeout is not None:
        try:
            future.get(timeout=sync_timeout)
        except Exception as exc:  # noqa: BLE001 - re-raise as our own type with context
            raise DeliveryError(f"publish failed for symbol={symbol} ts_id={tick.get('ts_id')}: {exc}") from exc
