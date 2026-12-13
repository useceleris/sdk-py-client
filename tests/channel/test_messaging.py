import asyncio
from typing import Any

import pytest

from tests.channel._messaging_helpers import bump_buffer, publish
from tests.channel._messaging_helpers import setup as setup
from tests.helpers.channel import (
    ChannelSetup,
    create_test_channel,
    establish,
)
from tests.helpers.tasks import failure_of, flush
from tests.helpers.timers import FakeTimers
from tests.helpers.websocket import FakeWebSocket
from useceleris_client import (
    CelerisConnectionError,
    ChannelError,
    ConfigurationError,
    Segment,
)

LISTENER_FAILURE = (
    "A listener callback raised an error; the channel caught it and kept running."
)


class TestSegmentProxies:
    async def test_creates_side_effect_free_stateless_proxies(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        first = setup.channel.segment("chat")
        second = setup.channel.segment("chat")

        assert isinstance(first, Segment)
        assert first is not second
        assert first.segment_id == "chat"
        assert setup.channel.default_segment().segment_id == "default"
        sockets[-1].send.assert_not_called()

    # end method test_creates_side_effect_free_stateless_proxies

    @pytest.mark.parametrize("identifier", ["", "bad\nid", "bad\rid", "\ud800", None])
    async def test_rejects_invalid_segment_identifiers(
        self, timers: FakeTimers, identifier: Any
    ) -> None:
        with pytest.raises(ConfigurationError, match=r"^Invalid segment ID\. "):
            create_test_channel(timers).channel.segment(identifier)

    # end method test_rejects_invalid_segment_identifiers

    async def test_shares_one_interest_count_across_instances(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        first = setup.channel.segment("chat").subscribe()
        second = setup.channel.segment("chat").subscribe()
        assert sockets[-1].sent_frames() == ["@SUB\n$4\nchat\n"]

        first.cancel()
        first.cancel()
        assert sockets[-1].sent_frames() == ["@SUB\n$4\nchat\n"]

        second.cancel()
        assert sockets[-1].sent_frames() == ["@SUB\n$4\nchat\n", "@UNSUB\n$4\nchat\n"]

    # end method test_shares_one_interest_count_across_instances

    async def test_multiplexes_segments_over_one_socket_another_channel_opens_another(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup.channel.segment("alpha").subscribe()
        setup.channel.segment("beta").subscribe()
        await setup.channel.segment("gamma").publish(b"x")
        assert len(sockets) == 1
        assert len(sockets[-1].sent_frames()) == 3

        await establish(
            create_test_channel(timers, channel_reference="room-2"), sockets
        )
        assert len(sockets) == 2

    # end method test_multiplexes_segments_over_one_socket_another_channel_opens_another

    async def test_never_sends_sub_or_unsub_for_the_default_segment(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        setup.channel.default_segment().subscribe().cancel()

        sockets[-1].send.assert_not_called()

    # end method test_never_sends_sub_or_unsub_for_the_default_segment


# end class TestSegmentProxies


class TestPublish:
    async def test_returns_on_local_acceptance_with_exact_bytes_and_a_generated_id(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        await setup.channel.default_segment().publish(b"hi")
        await setup.channel.segment("chat").publish(b"yo", message_id="m-1")

        assert sockets[-1].sent_frames() == [
            "@PUB\n$7\ndefault\n$11\ngenerated-1\n$2\nhi\n",
            "@PUB\n$4\nchat\n$3\nm-1\n$2\nyo\n",
        ]

    # end method test_returns_on_local_acceptance_with_exact_bytes_and_a_generated_id

    async def test_rejects_a_publish_with_not_connected_outside_recovery(
        self, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup = create_test_channel(timers, maximum_reconnect_attempts=1)
        segment = setup.channel.segment("chat")

        async def assert_refused(state: str) -> None:
            error = await failure_of(publish(segment, b"x"))
            assert isinstance(error, CelerisConnectionError)
            assert (error.code, str(error)) == (
                "NotConnected",
                f"Channel is not connected; it is {state}.",
            )

        # end function assert_refused

        await assert_refused("idle")

        connecting = asyncio.ensure_future(setup.channel.connect())
        await flush()
        await assert_refused("connecting")

        sockets[-1].open()
        await connecting
        sockets[-1].disconnect()
        await timers.advance(0)
        sockets[-1].fail()
        await flush()
        await assert_refused("failed")

        await setup.channel.close()
        await assert_refused("closed")

        for socket in sockets:
            socket.send.assert_not_called()

    # end method test_rejects_a_publish_with_not_connected_outside_recovery

    async def test_rejects_invalid_options_before_writing(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        segment = setup.channel.default_segment()

        error = await failure_of(publish(segment, b"x", message_id=""))
        assert isinstance(error, ConfigurationError)
        assert str(error) == "Invalid command. message_id: Must not be empty."

        untyped: Any = bytearray(b"x")
        error = await failure_of(publish(segment, untyped))
        assert isinstance(error, ConfigurationError)
        assert str(error) == "Invalid command. payload: Input should be a valid bytes."

        error = await failure_of(publish(segment, bytes(2 * 1024 * 1024)))
        assert isinstance(error, ConfigurationError)
        assert str(error).startswith("Encoded command exceeds 2 MiB.")
        sockets[-1].send.assert_not_called()

        await segment.publish(b"")
        assert sockets[-1].sent_frames() == [
            "@PUB\n$7\ndefault\n$11\ngenerated-3\n$0\n\n"
        ]

    # end method test_rejects_invalid_options_before_writing

    async def test_sends_your_own_id_unchanged_as_a_bulk_string_from_one_character(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        lobby = setup.channel.default_segment()

        await lobby.publish(b"x", message_id="a")
        await lobby.publish(b"y", message_id="order-1042:shipped é")

        assert sockets[-1].sent_frames() == [
            "@PUB\n$7\ndefault\n$1\na\n$1\nx\n",
            "@PUB\n$7\ndefault\n$21\norder-1042:shipped é\n$1\ny\n",
        ]

    # end method test_sends_your_own_id_unchanged_as_a_bulk_string_from_one_character

    async def test_refuses_your_own_id_when_empty_or_with_a_line_break(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        lobby = setup.channel.default_segment()
        line_break = (
            "Invalid command. message_id: "
            "Must not contain CR, LF or unpaired UTF-16 surrogates."
        )

        refusals = [
            ("", "Invalid command. message_id: Must not be empty."),
            ("a\nb", line_break),
            ("a\rb", line_break),
        ]

        for message_id, message in refusals:
            error = await failure_of(publish(lobby, b"x", message_id=message_id))
            assert isinstance(error, ConfigurationError)
            assert str(error) == message

        # Nothing was written; the control publish is the first frame.
        await lobby.publish(b"x", message_id="control")
        assert sockets[-1].sent_frames() == ["@PUB\n$7\ndefault\n$7\ncontrol\n$1\nx\n"]

    # end method test_refuses_your_own_id_when_empty_or_with_a_line_break

    async def test_queues_publishes_behind_a_full_writer_and_sends_them_on_drain(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        bump_buffer(socket)
        lobby = setup.channel.default_segment()

        for _ in range(64):
            await lobby.publish(b"x")

        queued = [publish(lobby, b"x") for _ in range(64)]
        await flush()

        error = await failure_of(publish(lobby, b"x"))
        assert isinstance(error, CelerisConnectionError)
        assert (error.code, str(error)) == (
            "Backpressure",
            "The publish queue is full (size 64). Retry once some publishes have "
            "gone out.",
        )
        assert socket.send.call_count == 64

        socket.buffered_amount = 0
        await timers.advance(50)
        await asyncio.gather(*queued)

        # The 64 that waited go out as 4 frames of 16.
        assert socket.send.call_count == 68
        assert len(socket.sent_commands()) == 128
        assert setup.channel.state == "connected"

    # end method test_queues_publishes_behind_a_full_writer_and_sends_them_on_drain

    async def test_maps_a_socket_send_failure_to_delivery_unknown(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)
        sockets[-1].send.side_effect = RuntimeError("synthetic-secret")

        error = await failure_of(publish(setup.channel.default_segment(), b"x"))

        assert isinstance(error, CelerisConnectionError)
        assert error.code == "DeliveryUnknown"
        assert setup.channel.state == "connected"
        assert errors == []

    # end method test_maps_a_socket_send_failure_to_delivery_unknown


# end class TestPublish


def publish_command(message_id: str, payload: str) -> str:
    return (
        f"@PUB\n$4\nchat\n${len(message_id)}\n{message_id}\n"
        f"${len(payload)}\n{payload}\n"
    )


# end function publish_command


class TestBatching:
    """A full socket buffer makes the writer hold every command until release."""

    @staticmethod
    async def release(socket: FakeWebSocket, timers: FakeTimers) -> None:
        socket.buffered_amount = 0
        await timers.advance(50)

    # end method release

    async def test_sends_the_commands_waiting_for_the_writer_as_one_array_in_order(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        socket.buffered_amount = 2 * 1024 * 1024
        chat = setup.channel.segment("chat")
        chat.subscribe()
        published = [
            publish(chat, b"m1", message_id="id-1"),
            publish(chat, b"m2", message_id="id-2"),
        ]
        await flush()
        socket.send.assert_not_called()

        await self.release(socket, timers)
        await asyncio.gather(*published)

        assert socket.sent_frames() == [
            "*3\n@SUB\n$4\nchat\n"
            + publish_command("id-1", "m1")
            + publish_command("id-2", "m2")
        ]

    # end method test_sends_the_commands_waiting_for_the_writer_as_one_array_in_order

    async def test_sends_a_single_waiting_command_without_an_array_header(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        socket.buffered_amount = 2 * 1024 * 1024
        published = publish(setup.channel.segment("chat"), b"x", message_id="id-1")
        await flush()

        await self.release(socket, timers)
        await published

        assert socket.sent_frames() == [publish_command("id-1", "x")]

    # end method test_sends_a_single_waiting_command_without_an_array_header

    async def test_packs_at_most_16_commands_into_one_frame(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        socket.buffered_amount = 2 * 1024 * 1024
        chat = setup.channel.segment("chat")
        identifiers = [f"m-{index}" for index in range(17)]
        published = [publish(chat, b"x", message_id=key) for key in identifiers]
        await flush()

        await self.release(socket, timers)
        await asyncio.gather(*published)

        frames = socket.sent_frames()
        assert len(frames) == 2
        assert frames[0].startswith("*16\n@PUB")
        assert frames[1] == publish_command("m-16", "x")
        assert socket.sent_commands() == [
            publish_command(key, "x") for key in identifiers
        ]

    # end method test_packs_at_most_16_commands_into_one_frame

    async def test_packs_commands_up_to_64_kib_with_the_array_header_and_no_further(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        # A publish here is 26 bytes of framing plus its payload, so `*2\n` and
        # payloads of 32 740 and 32 741 bytes make exactly 65 536.
        socket = sockets[-1]
        chat = setup.channel.segment("chat")
        socket.buffered_amount = 2 * 1024 * 1024
        fits = [
            publish(chat, bytes(32_740), message_id="a"),
            publish(chat, bytes(32_741), message_id="b"),
        ]
        await flush()

        await self.release(socket, timers)
        await asyncio.gather(*fits)

        assert socket.send.call_count == 1
        assert len(socket.send.call_args_list[0].args[0]) == 65_536

        socket.buffered_amount = 2 * 1024 * 1024
        overflows = [
            publish(chat, bytes(32_740), message_id="c"),
            publish(chat, bytes(32_742), message_id="d"),
        ]
        await flush()

        await self.release(socket, timers)
        await asyncio.gather(*overflows)

        assert socket.send.call_count == 3
        assert [frame[:4] for frame in socket.sent_frames()[1:]] == ["@PUB", "@PUB"]

    # end method test_packs_commands_up_to_64_kib_with_the_array_header_and_no_further

    async def test_sends_a_command_larger_than_64_kib_alone(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        socket.buffered_amount = 2 * 1024 * 1024
        chat = setup.channel.segment("chat")
        published = [
            publish(chat, b"x", message_id="a"),
            publish(chat, bytes(70 * 1024), message_id="b"),
            publish(chat, b"x", message_id="c"),
        ]
        await flush()

        await self.release(socket, timers)
        await asyncio.gather(*published)

        frames = socket.sent_frames()
        assert len(frames) == 3
        assert frames[0] == publish_command("a", "x")
        assert frames[1].startswith("@PUB\n$4\nchat\n$1\nb\n$71680\n")
        assert frames[2] == publish_command("c", "x")

    # end method test_sends_a_command_larger_than_64_kib_alone

    async def test_fails_every_publish_in_a_frame_the_socket_refuses(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        socket.buffered_amount = 2 * 1024 * 1024
        chat = setup.channel.segment("chat")
        published = [publish(chat, b"x", message_id=key) for key in ("a", "b", "c")]
        await flush()
        socket.send.side_effect = RuntimeError("synthetic-secret")

        await self.release(socket, timers)

        for task in published:
            error = await failure_of(task)
            assert isinstance(error, CelerisConnectionError)
            assert error.code == "DeliveryUnknown"

        assert socket.send.call_count == 1
        assert setup.channel.state == "connected"

    # end method test_fails_every_publish_in_a_frame_the_socket_refuses

    async def test_reconnects_when_a_refused_frame_carried_a_subscription_change(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        socket.buffered_amount = 2 * 1024 * 1024
        setup.channel.segment("chat").subscribe()
        published = publish(setup.channel.segment("lobby"), b"x", message_id="a")
        await flush()
        socket.send.side_effect = RuntimeError("synthetic-secret")

        await self.release(socket, timers)

        error = await failure_of(published)
        assert isinstance(error, CelerisConnectionError)
        assert error.code == "DeliveryUnknown"
        assert setup.channel.state == "reconnecting"

    # end method test_reconnects_when_a_refused_frame_carried_a_subscription_change

    async def test_takes_a_cancelled_publish_out_before_the_next_frame_is_packed(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        socket.buffered_amount = 2 * 1024 * 1024
        chat = setup.channel.segment("chat")
        first = publish(chat, b"x", message_id="a")
        cancelled = publish(chat, b"x", message_id="b")
        last = publish(chat, b"x", message_id="c")
        await flush()

        cancelled.cancel()
        await flush()

        await self.release(socket, timers)
        await asyncio.gather(first, last)

        assert cancelled.cancelled()
        assert socket.sent_frames() == [
            "*2\n" + publish_command("a", "x") + publish_command("c", "x")
        ]

    # end method test_takes_a_cancelled_publish_out_before_the_next_frame_is_packed


# end class TestBatching


class TestSubscriptionsAndFlush:
    async def test_flushes_registered_interests_on_connect_in_order(
        self, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup = create_test_channel(timers)
        setup.channel.segment("beta").subscribe()
        setup.channel.segment("alpha").subscribe()
        setup.channel.default_segment().subscribe()

        await establish(setup, sockets)

        assert sockets[-1].sent_commands() == ["@SUB\n$4\nbeta\n", "@SUB\n$5\nalpha\n"]

    # end method test_flushes_registered_interests_on_connect_in_order

    async def test_reflushes_interests_after_reconnect_and_skips_cancelled_ones(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup.channel.segment("chat").subscribe()
        dropped = setup.channel.segment("gone").subscribe()

        sockets[-1].disconnect()
        # Disconnected: no UNSUB, and absent from the next flush.
        dropped.cancel()
        await timers.advance(0)
        await flush()
        sockets[-1].open()
        await flush()

        assert setup.channel.state == "connected"
        assert sockets[-1].sent_frames() == ["@SUB\n$4\nchat\n"]

    # end method test_reflushes_interests_after_reconnect_and_skips_cancelled_ones

    async def test_sends_a_subscription_queued_behind_a_full_writer_first(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)
        socket = sockets[-1]
        bump_buffer(socket)

        for _ in range(64):
            await setup.channel.default_segment().publish(b"x")

        queued = publish(setup.channel.segment("lobby"), b"y")
        await flush()
        setup.channel.segment("chat").subscribe()
        assert socket.send.call_count == 64

        socket.buffered_amount = 0
        await timers.advance(50)
        await queued

        assert socket.sent_commands()[64:] == [
            "@SUB\n$4\nchat\n",
            "@PUB\n$5\nlobby\n$12\ngenerated-65\n$1\ny\n",
        ]
        assert setup.channel.state == "connected"
        assert errors == []

    # end method test_sends_a_subscription_queued_behind_a_full_writer_first

    async def test_restores_more_than_64_subscriptions_on_connect_as_it_drains(
        self, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup = create_test_channel(timers)

        for index in range(65):
            setup.channel.segment(f"segment-{index}").subscribe()

        pending = asyncio.ensure_future(setup.channel.connect())
        await flush()
        socket = sockets[-1]
        bump_buffer(socket)
        socket.open()
        await pending

        # 4 frames of 16 fill the writer's 64 commands.
        assert setup.channel.state == "connected"
        assert socket.send.call_count == 4
        assert len(socket.sent_commands()) == 64

        socket.buffered_amount = 0
        await timers.advance(50)

        assert socket.send.call_count == 5
        assert socket.sent_frames()[-1] == "@SUB\n$10\nsegment-64\n"

    # end method test_restores_more_than_64_subscriptions_on_connect_as_it_drains

    async def test_carries_nothing_from_a_failed_connect_into_the_next_one(
        self, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup = create_test_channel(timers)
        subscription = setup.channel.segment("chat").subscribe()

        failed = asyncio.ensure_future(setup.channel.connect())
        await flush()
        sockets[-1].send.side_effect = RuntimeError("synthetic-secret")
        sockets[-1].open()

        error = await failure_of(failed)
        assert isinstance(error, CelerisConnectionError)
        assert error.code == "Transport"
        assert setup.channel.state == "failed"

        subscription.cancel()
        await establish(setup, sockets)
        setup.channel.segment("lobby").subscribe()

        assert sockets[-1].sent_frames() == ["@SUB\n$5\nlobby\n"]

    # end method test_carries_nothing_from_a_failed_connect_into_the_next_one

    async def test_rejects_subscribe_on_a_closed_channel(
        self, timers: FakeTimers
    ) -> None:
        channel = create_test_channel(timers).channel
        await channel.close()

        with pytest.raises(
            CelerisConnectionError,
            match=r"^Channel is closed; create a new one with client\.channel\(\)\.$",
        ):
            channel.segment("chat").subscribe()

    # end method test_rejects_subscribe_on_a_closed_channel


# end class TestSubscriptionsAndFlush
