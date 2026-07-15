"""Redis-only collector canary contract shared by the consumer and health probe."""

from __future__ import annotations

import json
import logging
import re
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Optional

COLLECTOR_CANARY_TYPE = "collector_health_canary"
COLLECTOR_CANARY_VERSION = 1
COLLECTOR_CANARY_ACK_PREFIX = "collector_health_ack:v1"
COLLECTOR_CANARY_MAX_LIFETIME_MS = 300_000
COLLECTOR_CANARY_MAX_ACK_TTL_SECONDS = 300
COLLECTOR_CANARY_CLOCK_SKEW_MS = 5_000

_NONCE_PATTERN = re.compile(r"[0-9a-f]{32}")

logger = logging.getLogger(__name__)


class CollectorCanaryProbeError(RuntimeError):
    """Base probe failure safe to identify by class name in health logs."""


class CollectorCanaryTimeout(CollectorCanaryProbeError):
    pass


class CollectorCanaryAckMismatch(CollectorCanaryProbeError):
    pass


class CollectorCanaryProtocolError(CollectorCanaryProbeError):
    pass


@dataclass(frozen=True)
class CollectorCanary:
    nonce: str
    issued_at_ms: int
    expires_at_ms: int
    ack_ttl_seconds: int

    @property
    def ack_key(self) -> str:
        return collector_canary_ack_key(self.nonce)

    @property
    def ack_value(self) -> str:
        return collector_canary_ack_value(self.nonce)


def _strict_int(value: Any) -> Optional[int]:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _redis_text(value: Any) -> Optional[str]:
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return None
    return None


def collector_canary_ack_key(nonce: str) -> str:
    return f"{COLLECTOR_CANARY_ACK_PREFIX}:{nonce}"


def collector_canary_ack_value(nonce: str) -> str:
    return f"collector-health-canary:v{COLLECTOR_CANARY_VERSION}:{nonce}"


def parse_collector_canary(
    stream_data: Mapping[str, Any],
    *,
    now_ms: Optional[int] = None,
) -> Optional[CollectorCanary]:
    """Validate a health canary without performing Redis or database I/O."""

    if stream_data.get("type") != COLLECTOR_CANARY_TYPE:
        return None

    version = _strict_int(stream_data.get("version"))
    nonce = stream_data.get("nonce")
    issued_at_ms = _strict_int(stream_data.get("issued_at_ms"))
    expires_at_ms = _strict_int(stream_data.get("expires_at_ms"))
    ack_ttl_seconds = _strict_int(stream_data.get("ack_ttl_seconds"))

    if version != COLLECTOR_CANARY_VERSION:
        return None
    if not isinstance(nonce, str) or _NONCE_PATTERN.fullmatch(nonce) is None:
        return None
    if issued_at_ms is None or expires_at_ms is None or ack_ttl_seconds is None:
        return None
    if issued_at_ms < 0 or expires_at_ms <= issued_at_ms:
        return None
    if expires_at_ms - issued_at_ms > COLLECTOR_CANARY_MAX_LIFETIME_MS:
        return None
    if not 1 <= ack_ttl_seconds <= COLLECTOR_CANARY_MAX_ACK_TTL_SECONDS:
        return None

    current_ms = int(time.time() * 1000) if now_ms is None else now_ms
    if issued_at_ms > current_ms + COLLECTOR_CANARY_CLOCK_SKEW_MS:
        return None
    if expires_at_ms <= current_ms:
        return None

    return CollectorCanary(
        nonce=nonce,
        issued_at_ms=issued_at_ms,
        expires_at_ms=expires_at_ms,
        ack_ttl_seconds=ack_ttl_seconds,
    )


def is_collector_canary_stream_message(message_data: Mapping[str, Any]) -> bool:
    """Return true only for a structurally identifiable health stream entry."""

    payload = message_data.get("payload")
    payload_text = _redis_text(payload)
    if payload_text is None:
        return False
    try:
        stream_data = json.loads(payload_text)
    except (TypeError, json.JSONDecodeError):
        return False
    if not isinstance(stream_data, dict):
        return False
    issued_at_ms = _strict_int(stream_data.get("issued_at_ms"))
    if issued_at_ms is None:
        return False
    return parse_collector_canary(stream_data, now_ms=issued_at_ms) is not None


async def process_collector_canary(
    stream_data: Mapping[str, Any],
    redis_c: Any,
    *,
    now_ms: Optional[int] = None,
) -> bool:
    """Set the nonce-scoped acknowledgement for a valid, live canary.

    Invalid or expired health messages are deliberately consumable: returning
    ``True`` lets the normal consumer XACK them without touching meeting data.
    A Redis write failure remains retryable and therefore returns ``False``.
    """

    canary = parse_collector_canary(stream_data, now_ms=now_ms)
    if canary is None:
        logger.warning(
            "Rejected malformed or expired collector health canary; "
            "acknowledging without an acknowledgement key"
        )
        return True

    try:
        await redis_c.set(
            canary.ack_key,
            canary.ack_value,
            ex=canary.ack_ttl_seconds,
        )
    except Exception as exc:
        logger.error(
            "Collector health canary acknowledgement write failed (%s)",
            type(exc).__name__,
        )
        return False
    return True


def _new_nonce() -> str:
    return uuid.uuid4().hex


def _message_is_pending(client: Any, stream: str, group: str, message_id: Any) -> bool:
    entries = client.xpending_range(
        stream,
        group,
        min=message_id,
        max=message_id,
        count=1,
    )
    expected_id = _redis_text(message_id)
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        if _redis_text(entry.get("message_id")) == expected_id:
            return True
    return False


def run_collector_canary_probe(
    client: Any,
    *,
    stream: str,
    group: str,
    timeout_seconds: float,
    poll_seconds: float,
    ack_ttl_seconds: int,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
    wall_clock: Callable[[], float] = time.time,
    nonce_factory: Callable[[], str] = _new_nonce,
) -> None:
    """Publish a canary and wait for the real group to process and XACK it."""

    if timeout_seconds <= 0 or poll_seconds <= 0:
        raise CollectorCanaryProtocolError
    if not 1 <= ack_ttl_seconds <= COLLECTOR_CANARY_MAX_ACK_TTL_SECONDS:
        raise CollectorCanaryProtocolError

    nonce = nonce_factory()
    if not isinstance(nonce, str) or _NONCE_PATTERN.fullmatch(nonce) is None:
        raise CollectorCanaryProtocolError

    issued_at_ms = int(wall_clock() * 1000)
    validity_seconds = timeout_seconds + max(5.0, poll_seconds * 2)
    validity_ms = int(validity_seconds * 1000)
    if validity_ms > COLLECTOR_CANARY_MAX_LIFETIME_MS:
        raise CollectorCanaryProtocolError

    canary = CollectorCanary(
        nonce=nonce,
        issued_at_ms=issued_at_ms,
        expires_at_ms=issued_at_ms + validity_ms,
        ack_ttl_seconds=ack_ttl_seconds,
    )
    payload = json.dumps(
        {
            "type": COLLECTOR_CANARY_TYPE,
            "version": COLLECTOR_CANARY_VERSION,
            "nonce": canary.nonce,
            "issued_at_ms": canary.issued_at_ms,
            "expires_at_ms": canary.expires_at_ms,
            "ack_ttl_seconds": canary.ack_ttl_seconds,
        },
        separators=(",", ":"),
        sort_keys=True,
    )

    message_id: Any = None
    fully_acknowledged = False
    try:
        message_id = client.xadd(stream, {"payload": payload})
        deadline = monotonic() + timeout_seconds
        while True:
            acknowledgement = client.get(canary.ack_key)
            if acknowledgement is not None:
                if _redis_text(acknowledgement) != canary.ack_value:
                    raise CollectorCanaryAckMismatch
                if not _message_is_pending(client, stream, group, message_id):
                    fully_acknowledged = True
                    return

            now = monotonic()
            if now >= deadline:
                raise CollectorCanaryTimeout
            sleep(min(poll_seconds, max(0.0, deadline - now)))
    finally:
        try:
            client.delete(canary.ack_key)
        except Exception:
            # The acknowledgement's short TTL bounds interruption leftovers.
            pass
        if fully_acknowledged and message_id is not None:
            try:
                # Safe only after the group PEL proves the normal XACK completed.
                client.xdel(stream, message_id)
            except Exception:
                pass
