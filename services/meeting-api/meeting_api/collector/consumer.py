import logging
import asyncio
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, Mapping, Optional

import redis.asyncio as aioredis
import redis # For redis.exceptions

from .canary import is_collector_canary_stream_message
from .config import (
    REDIS_STREAM_NAME,
    REDIS_CONSUMER_GROUP,
    CONSUMER_NAME,
    PENDING_MSG_TIMEOUT_MS,
    PENDING_RECLAIM_BATCH_SIZE,
    PENDING_RECLAIM_INTERVAL_SECONDS,
    REDIS_STREAM_READ_COUNT,
    REDIS_STREAM_BLOCK_MS,
    REDIS_SPEAKER_EVENTS_STREAM_NAME,
    REDIS_SPEAKER_EVENTS_CONSUMER_GROUP
)
from .processors import process_stream_message, process_speaker_event_message

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PendingMessageMetadata:
    message_id: str
    idle_ms: int


@dataclass(frozen=True)
class ReclaimPassResult:
    inspected: int = 0
    stale: int = 0
    claimed: int = 0
    processed: int = 0
    acknowledged: int = 0
    errors: int = 0


def _redis_text(value: Any) -> Optional[str]:
    if isinstance(value, str):
        return value
    if isinstance(value, (bytes, bytearray)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:
            return None
    return None


def _nonnegative_int(value: Any) -> Optional[int]:
    if isinstance(value, bool):
        return None
    try:
        normalized = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return normalized if normalized >= 0 else None


def normalize_pending_message(
    metadata: Mapping[str, Any],
) -> Optional[PendingMessageMetadata]:
    """Normalize redis-py XPENDING metadata across current and legacy keys."""

    message_id = _redis_text(metadata.get("message_id"))
    if message_id is None:
        return None

    # redis-py 5+ exposes ``time_since_delivered``. ``idle`` is retained only
    # for compatibility with older fakes/clients and is not preferred when the
    # current key is present.
    idle_key = (
        "time_since_delivered"
        if "time_since_delivered" in metadata
        else "idle"
    )
    idle_ms = _nonnegative_int(metadata.get(idle_key))
    if idle_ms is None:
        return None
    return PendingMessageMetadata(message_id=message_id, idle_ms=idle_ms)


def _decode_stream_data(message_data: Any) -> Dict[str, Any]:
    if not isinstance(message_data, Mapping):
        raise TypeError("Redis stream message data must be a mapping")
    decoded: Dict[str, Any] = {}
    for raw_key, raw_value in message_data.items():
        key = _redis_text(raw_key)
        if key is None:
            raise ValueError("Redis stream field name is not valid UTF-8")
        value = _redis_text(raw_value)
        decoded[key] = raw_value if value is None else value
    return decoded


async def claim_stale_messages(
    redis_c: aioredis.Redis,
    *,
    timeout_ms: int = PENDING_MSG_TIMEOUT_MS,
    batch_size: int = PENDING_RECLAIM_BATCH_SIZE,
    processor: Optional[
        Callable[[str, Dict[str, Any], aioredis.Redis], Awaitable[bool]]
    ] = None,
) -> ReclaimPassResult:
    """Run one bounded stale pending recovery pass."""

    process_message = process_stream_message if processor is None else processor
    pending_details = await redis_c.xpending_range(
        name=REDIS_STREAM_NAME,
        groupname=REDIS_CONSUMER_GROUP,
        min="-",
        max="+",
        count=max(1, batch_size),
        idle=timeout_ms + 1,
    )
    normalized = [
        pending
        for detail in pending_details
        if isinstance(detail, Mapping)
        and (pending := normalize_pending_message(detail)) is not None
    ]
    stale_candidates = [pending for pending in normalized if pending.idle_ms > timeout_ms]
    result = ReclaimPassResult(
        inspected=len(pending_details),
        stale=len(stale_candidates),
    )
    if not stale_candidates:
        return result

    claimed_messages = await redis_c.xclaim(
        name=REDIS_STREAM_NAME,
        groupname=REDIS_CONSUMER_GROUP,
        consumername=CONSUMER_NAME,
        min_idle_time=timeout_ms,
        message_ids=[pending.message_id for pending in stale_candidates],
    )

    claimed = len(claimed_messages)
    processed = 0
    acknowledged = 0
    errors = 0
    for raw_message_id, raw_message_data in claimed_messages:
        message_id = _redis_text(raw_message_id)
        if message_id is None:
            errors += 1
            continue
        try:
            message_data = _decode_stream_data(raw_message_data)
            processed += 1
            success = await process_message(message_id, message_data, redis_c)
            if not success:
                errors += 1
                continue
            acked = await redis_c.xack(
                REDIS_STREAM_NAME,
                REDIS_CONSUMER_GROUP,
                message_id,
            )
            if acked:
                acknowledged += 1
                if is_collector_canary_stream_message(message_data):
                    try:
                        await redis_c.xdel(REDIS_STREAM_NAME, message_id)
                    except Exception as exc:
                        logger.warning(
                            "Acknowledged collector canary cleanup failed (%s)",
                            type(exc).__name__,
                        )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(
                "Stale pending message processing failed (%s); entry left pending",
                type(exc).__name__,
            )
            errors += 1

    final = ReclaimPassResult(
        inspected=result.inspected,
        stale=result.stale,
        claimed=claimed,
        processed=processed,
        acknowledged=acknowledged,
        errors=errors,
    )
    logger.info(
        "Stale pending recovery pass inspected=%d stale=%d claimed=%d "
        "processed=%d acknowledged=%d errors=%d",
        final.inspected,
        final.stale,
        final.claimed,
        final.processed,
        final.acknowledged,
        final.errors,
    )
    return final


async def reclaim_stale_messages_periodically(
    redis_c: aioredis.Redis,
    *,
    interval_seconds: float = PENDING_RECLAIM_INTERVAL_SECONDS,
    reclaim_pass: Optional[Callable[[aioredis.Redis], Awaitable[Any]]] = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Run non-overlapping reclaim passes for the collector's lifetime."""

    run_pass = claim_stale_messages if reclaim_pass is None else reclaim_pass
    interval = max(0.1, interval_seconds)
    while True:
        try:
            await run_pass(redis_c)
        except asyncio.CancelledError:
            logger.info("Stale pending recovery task cancelled")
            raise
        except Exception as exc:
            # A reclaim failure must never terminate the new-message consumer.
            logger.error(
                "Stale pending recovery pass failed (%s); retrying next interval",
                type(exc).__name__,
            )

        try:
            await sleep(interval)
        except asyncio.CancelledError:
            logger.info("Stale pending recovery task cancelled")
            raise

async def _ensure_group(redis_c: aioredis.Redis, stream: str, group: str) -> bool:
    """Create consumer group if missing. Returns True if group exists or was created."""
    try:
        await redis_c.xgroup_create(name=stream, groupname=group, id='0', mkstream=True)
        logger.info(f"Recreated consumer group '{group}' on stream '{stream}'.")
        return True
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" in str(e):
            return True
        logger.error(f"Failed to create consumer group '{group}' on '{stream}': {e}")
        return False
    except Exception as e:
        logger.error(f"Unexpected error creating consumer group '{group}': {e}")
        return False


async def consume_redis_stream(redis_c: aioredis.Redis):
    """Background task to consume transcription segments from Redis Stream."""
    last_processed_id = '>'
    logger.info(f"Starting main consumer loop for '{CONSUMER_NAME}', reading new messages ('>')...")

    while True:
        try:
            response = await redis_c.xreadgroup(
                groupname=REDIS_CONSUMER_GROUP,
                consumername=CONSUMER_NAME,
                streams={REDIS_STREAM_NAME: last_processed_id},
                count=REDIS_STREAM_READ_COUNT,
                block=REDIS_STREAM_BLOCK_MS
            )

            if not response:
                continue

            for stream_name_bytes, messages in response:
                message_ids_to_ack = []
                canary_ids_to_delete = []
                processed_count = 0

                for message_id_bytes, message_data_bytes in messages:
                    message_id_str = _redis_text(message_id_bytes)
                    if message_id_str is None:
                        logger.error("Received a stream message with an invalid identifier")
                        continue
                    message_data_decoded = _decode_stream_data(message_data_bytes)

                    should_ack = False
                    processed_count += 1
                    try:
                        should_ack = await process_stream_message(message_id_str, message_data_decoded, redis_c)
                    except Exception as exc:
                        logger.error(
                            "Critical stream processing error (%s)",
                            type(exc).__name__,
                            exc_info=True,
                        )
                        should_ack = False
                    if should_ack:
                        message_ids_to_ack.append(message_id_str)
                        if is_collector_canary_stream_message(message_data_decoded):
                            canary_ids_to_delete.append(message_id_str)

                if message_ids_to_ack:
                    try:
                        acked_count = await redis_c.xack(
                            REDIS_STREAM_NAME,
                            REDIS_CONSUMER_GROUP,
                            *message_ids_to_ack,
                        )
                        logger.debug(
                            "Acknowledged %d/%d processed stream messages",
                            acked_count,
                            processed_count,
                        )
                    except Exception as exc:
                        logger.error(
                            "Failed to acknowledge processed stream messages (%s)",
                            type(exc).__name__,
                            exc_info=True,
                        )
                        continue

                    if (
                        canary_ids_to_delete
                        and acked_count == len(message_ids_to_ack)
                    ):
                        try:
                            await redis_c.xdel(
                                REDIS_STREAM_NAME,
                                *canary_ids_to_delete,
                            )
                        except Exception as exc:
                            logger.warning(
                                "Acknowledged collector canary cleanup failed (%s)",
                                type(exc).__name__,
                            )

        except asyncio.CancelledError:
            logger.info("Redis Stream consumer task cancelled.")
            break
        except redis.exceptions.ConnectionError as e:
            logger.error(f"Redis connection error in stream consumer: {e}. Retrying after delay...", exc_info=True)
            await asyncio.sleep(5)
        except redis.exceptions.ResponseError as e:
            if "NOGROUP" in str(e):
                # Redis lost the group (eviction, flush, or restart). Recreate it.
                logger.warning(f"NOGROUP on stream '{REDIS_STREAM_NAME}' — recreating group '{REDIS_CONSUMER_GROUP}'")
                await _ensure_group(redis_c, REDIS_STREAM_NAME, REDIS_CONSUMER_GROUP)
                await asyncio.sleep(1)
            else:
                logger.error(f"Redis response error in stream consumer: {e}", exc_info=True)
                await asyncio.sleep(5)
        except Exception as e:
            logger.error(f"Unhandled error in Redis Stream consumer loop: {e}", exc_info=True)
            await asyncio.sleep(5)

async def consume_speaker_events_stream(redis_c: aioredis.Redis):
    """Background task to consume speaker events from Redis Stream."""
    consumer_name_speaker = f"{CONSUMER_NAME}-speaker"
    last_processed_id = '>'
    logger.info(f"Starting speaker event consumer loop for '{consumer_name_speaker}', reading new messages ('>')...")

    while True:
        try:
            response = await redis_c.xreadgroup(
                groupname=REDIS_SPEAKER_EVENTS_CONSUMER_GROUP,
                consumername=consumer_name_speaker,
                streams={REDIS_SPEAKER_EVENTS_STREAM_NAME: last_processed_id},
                count=REDIS_STREAM_READ_COUNT,
                block=REDIS_STREAM_BLOCK_MS
            )

            if not response:
                continue

            for stream_name_bytes, messages in response:
                message_ids_to_ack = []
                processed_count = 0

                for message_id_bytes, message_data_bytes in messages:
                    message_id_str = message_id_bytes.decode('utf-8') if isinstance(message_id_bytes, bytes) else message_id_bytes
                    message_data_decoded: Dict[str, Any] = {}
                    if isinstance(message_data_bytes, dict):
                        message_data_decoded = {k.decode('utf-8') if isinstance(k, bytes) else k:
                                                v.decode('utf-8') if isinstance(v, bytes) else v
                                                for k, v in message_data_bytes.items()}
                    else:
                        logger.error(f"[SpeakerConsumer] Unexpected message_data_bytes format for {message_id_str}: {type(message_data_bytes)}")
                        continue # Skip this message

                    should_ack = False
                    processed_count += 1
                    try:
                        should_ack = await process_speaker_event_message(message_id_str, message_data_decoded, redis_c)
                    except Exception as e:
                        logger.error(f"[SpeakerConsumer] Critical error during process_speaker_event_message call for {message_id_str}: {e}", exc_info=True)
                        should_ack = False

                    if should_ack:
                        message_ids_to_ack.append(message_id_str)

                if message_ids_to_ack:
                    try:
                        await redis_c.xack(REDIS_SPEAKER_EVENTS_STREAM_NAME, REDIS_SPEAKER_EVENTS_CONSUMER_GROUP, *message_ids_to_ack)
                        logger.debug(f"[SpeakerConsumer] Acknowledged {len(message_ids_to_ack)}/{processed_count} speaker event messages: {message_ids_to_ack}")
                    except Exception as e:
                        logger.error(f"[SpeakerConsumer] Failed to acknowledge speaker event messages {message_ids_to_ack}: {e}", exc_info=True)

        except asyncio.CancelledError:
            logger.info("[SpeakerConsumer] Speaker Events Redis Stream consumer task cancelled.")
            break
        except redis.exceptions.ConnectionError as e:
            logger.error(f"[SpeakerConsumer] Redis connection error in speaker event stream consumer: {e}. Retrying after delay...", exc_info=True)
            await asyncio.sleep(5)
        except redis.exceptions.ResponseError as e:
            if "NOGROUP" in str(e):
                logger.warning(f"[SpeakerConsumer] NOGROUP on stream '{REDIS_SPEAKER_EVENTS_STREAM_NAME}' — recreating group '{REDIS_SPEAKER_EVENTS_CONSUMER_GROUP}'")
                await _ensure_group(redis_c, REDIS_SPEAKER_EVENTS_STREAM_NAME, REDIS_SPEAKER_EVENTS_CONSUMER_GROUP)
                await asyncio.sleep(1)
            else:
                logger.error(f"[SpeakerConsumer] Redis response error in speaker event stream consumer: {e}", exc_info=True)
                await asyncio.sleep(5)
        except Exception as e:
            logger.error(f"[SpeakerConsumer] Unhandled error in Speaker Events Redis Stream consumer loop: {e}", exc_info=True)
            await asyncio.sleep(5)
