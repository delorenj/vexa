import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import urlunsplit

import pytest

from app import sync


def _https_url(host: str, path: str, query: str = "") -> str:
    return urlunsplit(("https", host, path, query, ""))


TEAMS_LONG_URL = _https_url(
    "teams.microsoft.com",
    "/l/meetup-join/19%3ameeting_c3ludGhldGljLWNhbGVuZGFyLXRlc3Q%40thread.v2/0",
    "context=%7B%22Tid%22%3A%22test-tenant%22%7D",
)
GOOGLE_MEET_URL = _https_url("meet.google.com", "/abc-defg-hij")
ZOOM_URL = _https_url("zoom.us", "/j/12345678901", "pwd=testpass")


def _result(*, events=None, scalar=None):
    result = MagicMock()
    result.scalars.return_value.all.return_value = events or []
    result.scalar_one_or_none.return_value = scalar
    return result


@pytest.mark.parametrize(
    ("platform", "meeting_url", "expected_payload"),
    [
        (
            "teams",
            TEAMS_LONG_URL,
            {
                "platform": "teams",
                "meeting_url": TEAMS_LONG_URL,
                "bot_name": "Vexa - Planning",
            },
        ),
        (
            "google_meet",
            GOOGLE_MEET_URL,
            {
                "platform": "google_meet",
                "native_meeting_id": "abc-defg-hij",
                "bot_name": "Vexa - Planning",
            },
        ),
        (
            "zoom",
            ZOOM_URL,
            {
                "platform": "zoom",
                "native_meeting_id": "12345678901",
                "bot_name": "Vexa - Planning",
            },
        ),
    ],
)
def test_schedule_upcoming_bots_uses_platform_request_shape(
    platform, meeting_url, expected_payload
):
    event = SimpleNamespace(
        id=17,
        user_id=5,
        platform=platform,
        meeting_url=meeting_url,
        title="Planning",
    )
    user = SimpleNamespace(
        data={"google_calendar": {"preferences": {"auto_join": True}}}
    )
    db = AsyncMock()
    db.execute.side_effect = [
        _result(events=[event]),
        _result(scalar=user),
        MagicMock(),
    ]

    response = MagicMock(status_code=201)
    response.json.return_value = {"id": 41}
    client = AsyncMock()
    client.post.return_value = response
    client_context = AsyncMock()
    client_context.__aenter__.return_value = client
    client_context.__aexit__.return_value = False

    with patch.object(sync.httpx, "AsyncClient", return_value=client_context):
        scheduled = asyncio.run(sync.schedule_upcoming_bots(db))

    assert scheduled == 1
    client.post.assert_awaited_once()
    payload = client.post.await_args.kwargs["json"]
    assert payload == expected_payload
    assert ("meeting_url" in payload) is (platform == "teams")
    assert ("native_meeting_id" in payload) is (platform != "teams")
    db.commit.assert_awaited_once()
