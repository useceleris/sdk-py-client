import asyncio
from typing import Any

import pytest

from tests.helpers.channel import (
    ChannelSetup,
    create_test_channel,
    establish,
)
from tests.helpers.timers import FakeTimers
from tests.helpers.websocket import FakeWebSocket
from useceleris_client import (
    MessageMetadata,
    Segment,
)

LISTENER_FAILURE = (
    "A listener callback raised an error; the channel caught it and kept running."
)


@pytest.fixture
async def setup(sockets: list[FakeWebSocket], timers: FakeTimers) -> ChannelSetup:
    return await establish(create_test_channel(timers), sockets)


# end function setup


def bump_buffer(socket: FakeWebSocket) -> None:
    def bump(data: bytes) -> None:
        socket.buffered_amount += 1

    # end function bump

    socket.send.side_effect = bump


# end function bump_buffer


def record_ids(segment: Segment) -> list[str]:
    delivered: list[str] = []

    def record(payload: bytes, metadata: MessageMetadata) -> None:
        delivered.append(metadata.message_id)

    # end function record

    segment.on_message(record)
    return delivered


# end function record_ids


def publish(segment: Segment, payload: bytes, **options: Any) -> "asyncio.Task[None]":
    return asyncio.ensure_future(segment.publish(payload, **options))


# end function publish
