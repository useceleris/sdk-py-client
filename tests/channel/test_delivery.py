import asyncio
from collections.abc import Callable
from typing import Any

import pytest

from tests.channel._messaging_helpers import record_ids
from tests.channel._messaging_helpers import setup as setup
from tests.helpers.channel import (
    ChannelSetup,
    create_test_channel,
    error_frame,
    establish,
    message_frame,
)
from tests.helpers.tasks import flush
from tests.helpers.timers import FakeTimers
from tests.helpers.websocket import FakeWebSocket
from useceleris_client import (
    ChannelError,
    MessageMetadata,
    ProtocolError,
    ServerError,
)

LISTENER_FAILURE = (
    "A listener callback raised an error; the channel caught it and kept running."
)


class TestDeliveryAndDedup:
    async def test_routes_messages_to_their_segments_listeners_only(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        chat = record_ids(setup.channel.segment("chat"))
        lobby = record_ids(setup.channel.default_segment())

        sockets[-1].receive(message_frame("chat", "id-1", "hi"))
        sockets[-1].receive(message_frame("default", "id-2", "yo"))
        sockets[-1].receive(message_frame("other", "id-3", "no"))

        assert chat == ["id-1"]
        assert lobby == ["id-2"]

    # end method test_routes_messages_to_their_segments_listeners_only

    async def test_delivers_to_every_listener_and_preserves_fields(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        seen: list[tuple[bytes, MessageMetadata]] = []

        def record(payload: bytes, metadata: MessageMetadata) -> None:
            seen.append((payload, metadata))

        # end function record

        setup.channel.segment("chat").on_message(record)
        setup.channel.segment("chat").on_message(record)

        sockets[-1].receive(message_frame("chat", "id-1", "hi"))

        assert len(seen) == 2
        assert seen[0] == (
            b"hi",
            MessageMetadata(
                token_reference="user",
                segment_id="chat",
                message_id="id-1",
                timestamp=1,
            ),
        )

    # end method test_delivers_to_every_listener_and_preserves_fields

    async def test_deduplicates_by_id_recording_ids_even_without_listeners(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        sockets[-1].receive(message_frame("chat", "id-1", "hi"))
        delivered = record_ids(setup.channel.segment("chat"))
        sockets[-1].receive(message_frame("chat", "id-1", "hi"))
        sockets[-1].receive(message_frame("chat", "id-2", "hi"))
        sockets[-1].receive(message_frame("chat", "id-2", "hi"))

        assert delivered == ["id-2"]

    # end method test_deduplicates_by_id_recording_ids_even_without_listeners

    async def test_evicts_the_oldest_id_beyond_the_window_size(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        delivered = record_ids(setup.channel.segment("chat"))

        sockets[-1].receive(message_frame("chat", "id-0", "x"))

        for index in range(1, 1025):
            sockets[-1].receive(message_frame("chat", f"id-{index}", "x"))

        sockets[-1].receive(message_frame("chat", "id-0", "x"))

        assert len(delivered) == 1026
        assert delivered[-1] == "id-0"

    # end method test_evicts_the_oldest_id_beyond_the_window_size

    async def test_keeps_the_window_across_reconnect_and_clears_it_on_connect(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        delivered = record_ids(setup.channel.segment("chat"))
        setup.channel.segment("chat").subscribe()

        sockets[-1].receive(message_frame("chat", "id-1", "x"))
        sockets[-1].disconnect()
        await timers.advance(0)
        await flush()
        sockets[-1].open()
        await flush()
        sockets[-1].receive(message_frame("chat", "id-1", "x"))
        assert delivered == ["id-1"]

        await setup.channel.close()
        fresh = await establish(create_test_channel(timers), sockets)
        redelivered = record_ids(fresh.channel.segment("chat"))
        sockets[-1].receive(message_frame("chat", "id-1", "x"))
        assert redelivered == ["id-1"]

    # end method test_keeps_the_window_across_reconnect_and_clears_it_on_connect

    async def test_drops_a_null_id_message_without_dropping_the_connection(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)
        delivered = record_ids(setup.channel.segment("chat"))

        sockets[-1].receive(message_frame("chat", None, "x"))

        assert delivered == []
        assert len(errors) == 1
        assert isinstance(errors[0], ProtocolError)
        assert str(errors[0]) == (
            "Server message is missing its identifier. Field: message_id, byte "
            "offset 0."
        )
        # The message is undeliverable because it cannot be deduplicated, but
        # that is one frame's problem, not the connection's (DECODE-01).
        assert setup.channel.state == "connected"
        sockets[-1].close.assert_not_called()
        assert timers.count == 0

    # end method test_drops_a_null_id_message_without_dropping_the_connection

    async def test_skips_an_internal_node_command_without_reporting_it(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        errors: list[ChannelError] = []
        states: list[str] = []
        setup.channel.events().on_error(errors.append)
        setup.channel.events().on_state_change(states.append)
        delivered = record_ids(setup.channel.segment("chat"))

        sockets[-1].receive(b"@NODE_PUB\n+node-1\n$4\nbody\n")
        sockets[-1].receive(message_frame("chat", "id-1", "x"))

        assert errors == []
        assert states == []
        assert delivered == ["id-1"]

    # end method test_skips_an_internal_node_command_without_reporting_it

    async def test_reports_error_frames_while_staying_connected(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)
        delivered = record_ids(setup.channel.segment("chat"))

        # The server greets every connect with untagged prose notices.
        sockets[-1].receive(b'@SERVER_MSG\n:1\n$29\nSuccessfully connected to "x"\n')
        sockets[-1].receive(error_frame("RateLimitError", "slow down"))
        sockets[-1].receive(message_frame("chat", "id-1", "x"))

        # The server's own fields reach the consumer (ERR-01).
        assert len(errors) == 1
        error = errors[0]
        assert isinstance(error, ServerError)
        assert (error.type, error.sub_type, str(error), error.resource) == (
            "RateLimitError",
            None,
            "slow down",
            None,
        )
        assert setup.channel.state == "connected"
        assert delivered == ["id-1"]

    # end method test_reports_error_frames_while_staying_connected

    async def test_reports_a_permission_denial_with_its_command_and_segment(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)
        delivered = record_ids(setup.channel.segment("chat"))

        # A denied publish returns locally; the error arrives afterwards.
        await setup.channel.segment("chat").publish(b"x")
        sockets[-1].receive(
            error_frame("PermissionDeniedError", "denied", "PUB", "$4\nchat\n")
        )
        sockets[-1].receive(message_frame("chat", "id-1", "x"))

        assert len(errors) == 1
        error = errors[0]
        assert isinstance(error, ServerError)
        assert (error.type, error.sub_type, str(error), error.resource) == (
            "PermissionDeniedError",
            "PUB",
            "denied",
            "chat",
        )
        assert setup.channel.state == "connected"
        assert delivered == ["id-1"]

    # end method test_reports_a_permission_denial_with_its_command_and_segment

    @pytest.mark.parametrize(
        "type",
        [
            "ParserError",
            "SendError",
            "PermissionDeniedError",
            "RateLimitError",
            "MessageSizeLimitError",
            "InternalError",
            # A type a newer server adds still reaches the consumer.
            "SomeFutureError",
        ],
    )
    async def test_surfaces_an_error_frame_with_every_field(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], type: str
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)

        sockets[-1].receive(error_frame(type, "what happened", "SUB", "*2\n+a\n:7\n"))

        assert len(errors) == 1
        error = errors[0]
        assert isinstance(error, ServerError)
        assert (error.type, error.sub_type, str(error), error.resource) == (
            type,
            "SUB",
            "what happened",
            ("a", 7),
        )
        assert setup.channel.state == "connected"

    # end method test_surfaces_an_error_frame_with_every_field

    async def test_surfaces_the_servers_message_size_rejection_exactly(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        errors: list[ChannelError] = []
        message = (
            "Message size limit exceeded; payload size = 65537 bytes; size limit = "
            "64 KB"
        )
        setup.channel.events().on_error(errors.append)

        sockets[-1].receive(error_frame("MessageSizeLimitError", message))

        assert isinstance(errors[0], ServerError)
        assert (errors[0].type, str(errors[0])) == ("MessageSizeLimitError", message)

    # end method test_surfaces_the_servers_message_size_rejection_exactly

    async def test_never_fails_while_delivering_a_malformed_error_message(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)

        sockets[-1].receive(b"-Err\n+SendError\n$-1\n$6\nbad \xff\xfe\n$-1\n")

        assert len(errors) == 1
        assert isinstance(errors[0], ServerError)
        assert errors[0].type == "SendError"
        assert str(errors[0]).startswith("bad ")
        assert setup.channel.state == "connected"

    # end method test_never_fails_while_delivering_a_malformed_error_message

    async def test_strips_a_leading_byte_order_mark_from_an_error_message(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)

        sockets[-1].receive(b"-Err\n+SendError\n$-1\n$6\n\xef\xbb\xbfbad\n$-1\n")

        assert str(errors[0]) == "bad"

    # end method test_strips_a_leading_byte_order_mark_from_an_error_message

    async def test_contains_throwing_listeners_and_honors_mid_dispatch_disposal(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        errors: list[ChannelError] = []
        order: list[str] = []
        setup.channel.events().on_error(errors.append)
        dispose_second: Callable[[], None] = lambda: None  # noqa: E731

        def first(payload: bytes, metadata: MessageMetadata) -> None:
            order.append("first")
            dispose_second()
            raise RuntimeError("listener-secret")

        # end function first

        setup.channel.segment("chat").on_message(first)
        dispose_second = setup.channel.segment("chat").on_message(
            lambda payload, metadata: order.append("second")
        )
        setup.channel.segment("chat").on_message(
            lambda payload, metadata: order.append("third")
        )

        sockets[-1].receive(message_frame("chat", "id-1", "x"))

        assert order == ["first", "third"]
        assert len(errors) == 1
        assert str(errors[0]) == LISTENER_FAILURE
        assert setup.channel.state == "connected"

    # end method test_contains_throwing_listeners_and_honors_mid_dispatch_disposal

    async def test_fans_out_nested_arrays_preserving_arrival_order(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        delivered = record_ids(setup.channel.segment("chat"))
        first = "@MSG\n$4\nuser\n$4\nchat\n$4\nal-1\n:1\n$1\na\n"
        second = "@MSG\n$4\nuser\n$4\nchat\n$4\nal-2\n:2\n$1\nb\n"

        sockets[-1].receive(f"*2\n{first}{second}".encode())

        assert delivered == ["al-1", "al-2"]

    # end method test_fans_out_nested_arrays_preserving_arrival_order


# end class TestDeliveryAndDedup


class TestChannelWideDelivery:
    async def test_receives_every_segments_deliveries_with_or_without_listeners(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        seen: list[str] = []

        def record(payload: bytes, metadata: MessageMetadata) -> None:
            seen.append(f"{metadata.segment_id}:{payload.decode()}")

        # end function record

        setup.channel.events().on_message(record)
        setup.channel.segment("chat").on_message(lambda payload, metadata: None)

        sockets[-1].receive(message_frame("chat", "id-1", "hi"))
        sockets[-1].receive(message_frame("default", "id-2", "yo"))
        sockets[-1].receive(message_frame("no-listener", "id-3", "ok"))

        assert seen == ["chat:hi", "default:yo", "no-listener:ok"]

    # end method test_receives_every_segments_deliveries_with_or_without_listeners

    async def test_runs_after_the_segments_listeners_in_the_same_dispatch(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        order: list[str] = []
        setup.channel.events().on_message(
            lambda payload, metadata: order.append("channel")
        )
        setup.channel.segment("chat").on_message(
            lambda payload, metadata: order.append("segment")
        )

        sockets[-1].receive(message_frame("chat", "id-1", "x"))

        assert order == ["segment", "channel"]

    # end method test_runs_after_the_segments_listeners_in_the_same_dispatch

    async def test_sees_a_duplicate_once_and_never_a_delivery_without_an_id(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        delivered: list[str] = []
        setup.channel.events().on_message(
            lambda payload, metadata: delivered.append(metadata.message_id)
        )

        sockets[-1].receive(message_frame("chat", "id-1", "x"))
        sockets[-1].receive(message_frame("other", "id-1", "x"))
        sockets[-1].receive(message_frame("chat", None, "x"))

        assert delivered == ["id-1"]

    # end method test_sees_a_duplicate_once_and_never_a_delivery_without_an_id

    async def test_contains_a_raising_listener_and_stops_after_disposal(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        errors: list[ChannelError] = []
        delivered: list[str] = []
        setup.channel.events().on_error(errors.append)

        def raise_failure(payload: bytes, metadata: MessageMetadata) -> None:
            raise RuntimeError("listener-secret")

        # end function raise_failure

        stop_raising = setup.channel.events().on_message(raise_failure)
        stop_recording = setup.channel.events().on_message(
            lambda payload, metadata: delivered.append(metadata.message_id)
        )

        sockets[-1].receive(message_frame("chat", "id-1", "x"))
        stop_raising()
        stop_recording()
        sockets[-1].receive(message_frame("chat", "id-2", "x"))

        assert delivered == ["id-1"]
        assert len(errors) == 1
        assert str(errors[0]) == LISTENER_FAILURE
        assert setup.channel.state == "connected"

    # end method test_contains_a_raising_listener_and_stops_after_disposal

    async def test_puts_nothing_on_the_wire_for_a_listener_alone(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        setup.channel.segment("chat").on_message(lambda payload, metadata: None)
        setup.channel.events().on_message(lambda payload, metadata: None)

        sockets[-1].send.assert_not_called()

    # end method test_puts_nothing_on_the_wire_for_a_listener_alone

    async def test_removes_only_its_own_channel_listener(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        delivered: list[str] = []
        remove_channel_listener = setup.channel.events().on_message(
            lambda payload, metadata: delivered.append("removed")
        )
        setup.channel.events().on_message(
            lambda payload, metadata: delivered.append("channel")
        )
        setup.channel.segment("chat").on_message(
            lambda payload, metadata: delivered.append("segment")
        )
        setup.channel.segment("chat").subscribe()

        remove_channel_listener()
        remove_channel_listener()
        sockets[-1].receive(message_frame("chat", "id-1", "x"))

        assert delivered == ["segment", "channel"]
        assert sockets[-1].sent_frames() == ["@SUB\n$4\nchat\n"]

    # end method test_removes_only_its_own_channel_listener

    # The server decides what arrives; the SDK never gates on subscriptions.
    async def test_delivers_whatever_the_subscription_state(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        delivered = record_ids(setup.channel.segment("chat"))
        setup.channel.segment("chat").subscribe().cancel()

        sockets[-1].receive(message_frame("chat", "id-1", "x"))

        assert delivered == ["id-1"]

    # end method test_delivers_whatever_the_subscription_state


# end class TestChannelWideDelivery


async def test_contains_a_listener_that_raises_cancelled_error(
    setup: ChannelSetup, sockets: list[FakeWebSocket]
) -> None:
    # Reading the result of a cancelled future raises CancelledError, which is
    # not an Exception; it is still the listener's own failure.
    errors: list[ChannelError] = []
    delivered: list[str] = []
    setup.channel.events().on_error(errors.append)

    def read_cancelled(payload: bytes, metadata: MessageMetadata) -> None:
        cancelled = asyncio.get_running_loop().create_future()
        cancelled.cancel()
        cancelled.result()

    # end function read_cancelled

    setup.channel.segment("chat").on_message(read_cancelled)
    setup.channel.segment("chat").on_message(
        lambda payload, metadata: delivered.append(metadata.message_id)
    )

    sockets[-1].receive(message_frame("chat", "id-1", "x"))
    sockets[-1].receive(message_frame("chat", "id-2", "x"))

    assert delivered == ["id-1", "id-2"]
    assert [str(error) for error in errors] == [LISTENER_FAILURE] * 2
    assert setup.channel.state == "connected"


# end function test_contains_a_listener_that_raises_cancelled_error


async def test_clears_the_dedup_window_on_an_explicit_connect(
    sockets: list[FakeWebSocket], timers: FakeTimers
) -> None:
    setup = await establish(create_test_channel(timers), sockets)
    delivered = record_ids(setup.channel.segment("chat"))
    sockets[-1].receive(message_frame("chat", "id-1", "x"))

    # Ten failed reconnects leave the channel failed; connecting again is a
    # fresh start.
    sockets[-1].disconnect()

    for _ in range(10):
        await timers.advance(30_000)
        sockets[-1].fail()

    await flush()
    assert setup.channel.state == "failed"

    await establish(setup, sockets)
    sockets[-1].receive(message_frame("chat", "id-1", "x"))

    assert delivered == ["id-1", "id-1"]


# end function test_clears_the_dedup_window_on_an_explicit_connect


async def test_holds_exactly_1024_ids_in_the_dedup_window(
    setup: ChannelSetup, sockets: list[FakeWebSocket]
) -> None:
    delivered = record_ids(setup.channel.segment("chat"))

    for index in range(1024):
        sockets[-1].receive(message_frame("chat", f"id-{index}", "x"))

    sockets[-1].receive(message_frame("chat", "id-0", "x"))

    assert len(delivered) == 1024


# end function test_holds_exactly_1024_ids_in_the_dedup_window


async def test_reports_a_listener_that_returns_a_coroutine(
    setup: ChannelSetup, sockets: list[FakeWebSocket]
) -> None:
    # Not an async def, so registration accepts it; the coroutine it returns
    # would never run.
    errors: list[ChannelError] = []
    handled: list[bytes] = []
    setup.channel.events().on_error(errors.append)

    async def handle(payload: bytes) -> None:
        handled.append(payload)

    # end function handle

    # Typing refuses it; an untyped caller can still pass it.
    untyped: Any = lambda payload, metadata: handle(payload)  # noqa: E731
    setup.channel.segment("chat").on_message(untyped)

    sockets[-1].receive(message_frame("chat", "id-1", "x"))

    assert handled == []
    assert [str(error) for error in errors] == [LISTENER_FAILURE]


# end function test_reports_a_listener_that_returns_a_coroutine
