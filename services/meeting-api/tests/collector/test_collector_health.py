"""PEL-aware /health/collector endpoint regression tests."""

import json
from unittest.mock import AsyncMock

import pytest

from meeting_api.collector.config import (
    PENDING_HEALTH_SCAN_LIMIT,
    PENDING_MSG_TIMEOUT_MS,
)
from meeting_api.collector.db_writer import (
    COLLECTOR_INVALID_QUARANTINE_INDEX,
    DEFERRED_LIVE_QUARANTINE_INDEX,
)
from meeting_api.main import app, health_collector

EXPECTED_KEYS = {
    "lag",
    "pending_count",
    "oldest_pending_idle_ms",
    "consumer_count",
    "max_consumer_idle_ms",
    "deferred_live_quarantine_meetings",
    "collector_invalid_quarantine_meetings",
    "stale_threshold_ms",
}


@pytest.fixture
def set_health_redis():
    sentinel = object()
    previous = getattr(app.state, "redis_client", sentinel)

    def setter(redis_c):
        app.state.redis_client = redis_c

    yield setter

    if previous is sentinel:
        del app.state.redis_client
    else:
        app.state.redis_client = previous


def response_payload(response):
    return json.loads(response.body.decode("utf-8"))


def fake_redis(
    *,
    lag=0,
    pending=None,
    consumer_idle=0,
    deferred_quarantine=0,
    invalid_quarantine=0,
):
    pending = [] if pending is None else pending
    redis_c = AsyncMock()
    redis_c.xinfo_groups.return_value = [
        {"name": "collector_group", "lag": lag, "pending": len(pending)}
    ]
    redis_c.xpending_range.return_value = pending
    redis_c.xinfo_consumers.return_value = [
        {"name": "collector-main", "idle": consumer_idle}
    ]

    async def quarantine_count(key):
        if key == DEFERRED_LIVE_QUARANTINE_INDEX:
            return deferred_quarantine
        if key == COLLECTOR_INVALID_QUARANTINE_INDEX:
            return invalid_quarantine
        raise AssertionError(f"unexpected quarantine index: {key}")

    redis_c.scard.side_effect = quarantine_count
    return redis_c


@pytest.mark.asyncio
async def test_stale_pel_returns_503_even_when_lag_is_zero(set_health_redis):
    redis_c = fake_redis(
        lag=0,
        pending=[
            {
                "message_id": "sensitive-stream-id",
                "consumer": "collector-main",
                "time_since_delivered": PENDING_MSG_TIMEOUT_MS + 1,
                "times_delivered": 1,
            }
        ],
        consumer_idle=123,
    )
    set_health_redis(redis_c)

    response = await health_collector()
    payload = response_payload(response)

    assert response.status_code == 503
    assert payload == {
        "lag": 0,
        "pending_count": 1,
        "oldest_pending_idle_ms": PENDING_MSG_TIMEOUT_MS + 1,
        "consumer_count": 1,
        "max_consumer_idle_ms": 123,
        "deferred_live_quarantine_meetings": 0,
        "collector_invalid_quarantine_meetings": 0,
        "stale_threshold_ms": PENDING_MSG_TIMEOUT_MS,
    }
    assert "sensitive-stream-id" not in response.body.decode("utf-8")
    assert set(payload) == EXPECTED_KEYS
    assert all(value is None or isinstance(value, int) for value in payload.values())


@pytest.mark.asyncio
async def test_no_pending_entries_returns_200(set_health_redis):
    redis_c = fake_redis(lag=0, pending=[], consumer_idle=50)
    set_health_redis(redis_c)

    response = await health_collector()

    assert response.status_code == 200
    assert response_payload(response)["oldest_pending_idle_ms"] == 0
    redis_c.xpending_range.assert_not_awaited()


@pytest.mark.asyncio
async def test_fresh_pending_entries_return_200(set_health_redis):
    redis_c = fake_redis(
        pending=[
            {
                "message_id": b"1-0",
                "time_since_delivered": PENDING_MSG_TIMEOUT_MS,
            }
        ]
    )
    set_health_redis(redis_c)

    response = await health_collector()

    assert response.status_code == 200
    assert response_payload(response)["pending_count"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("deferred_quarantine", "invalid_quarantine", "expected_field"),
    [
        (1, 0, "deferred_live_quarantine_meetings"),
        (0, 1, "collector_invalid_quarantine_meetings"),
    ],
)
async def test_any_transcript_quarantine_returns_actionable_503(
    set_health_redis,
    deferred_quarantine,
    invalid_quarantine,
    expected_field,
):
    redis_c = fake_redis(
        deferred_quarantine=deferred_quarantine,
        invalid_quarantine=invalid_quarantine,
    )
    set_health_redis(redis_c)

    response = await health_collector()
    payload = response_payload(response)

    assert response.status_code == 503
    assert payload[expected_field] == 1
    assert set(payload) == EXPECTED_KEYS


@pytest.mark.asyncio
async def test_redis_inspection_error_is_safe_503_with_stable_shape(set_health_redis):
    redis_c = AsyncMock()
    redis_c.xinfo_groups.side_effect = RuntimeError("must not escape")
    set_health_redis(redis_c)

    response = await health_collector()
    payload = response_payload(response)

    assert response.status_code == 503
    assert set(payload) == EXPECTED_KEYS
    assert payload["stale_threshold_ms"] == PENDING_MSG_TIMEOUT_MS
    assert all(
        value is None for key, value in payload.items() if key != "stale_threshold_ms"
    )


@pytest.mark.asyncio
async def test_excessive_pending_backlog_fails_closed_without_unbounded_scan(
    set_health_redis,
):
    redis_c = AsyncMock()
    redis_c.xinfo_groups.return_value = [
        {
            "name": "collector_group",
            "lag": 0,
            "pending": PENDING_HEALTH_SCAN_LIMIT + 1,
        }
    ]
    redis_c.xinfo_consumers.return_value = [
        {"name": "collector-main", "idle": 100}
    ]
    redis_c.scard.return_value = 0
    set_health_redis(redis_c)

    response = await health_collector()
    payload = response_payload(response)

    assert response.status_code == 503
    assert payload["pending_count"] == PENDING_HEALTH_SCAN_LIMIT + 1
    assert payload["oldest_pending_idle_ms"] is None
    redis_c.xpending_range.assert_not_awaited()
