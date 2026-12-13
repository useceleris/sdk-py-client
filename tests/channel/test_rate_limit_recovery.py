import asyncio

from tests.channel._messaging_helpers import publish
from tests.channel._messaging_helpers import setup as setup
from tests.helpers.channel import (
    ChannelSetup,
    create_test_channel,
    error_frame,
    establish,
)
from tests.helpers.tasks import failure_of, flush
from tests.helpers.timers import FakeTimers
from tests.helpers.websocket import FakeWebSocket
from useceleris_client import (
    CelerisConnectionError,
    ChannelError,
    ServerError,
)

LISTENER_FAILURE = (
    "A listener callback raised an error; the channel caught it and kept running."
)


def rate_limit_frame() -> bytes:
    return error_frame("RateLimitError", "Rate limit exceeded")


# end function rate_limit_frame


# Eight limits in a row, each followed by its resend round: from here on the
# limit is treated as a used-up quota.
async def exhaust_rate_limit(socket: FakeWebSocket, timers: FakeTimers) -> None:
    for _ in range(8):
        socket.receive(rate_limit_frame())
        await timers.advance(31_000)


# end function exhaust_rate_limit


class TestRateLimitRecovery:
    # R1, R3
    async def test_pauses_then_resends_recent_subscriptions_before_recent_publishes(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)
        chat = setup.channel.segment("chat")
        lobby = setup.channel.segment("lobby")
        chat.subscribe()
        chat.subscribe_presence()
        await lobby.publish(b"a")
        socket = sockets[-1]
        socket.send.reset_mock()

        socket.receive(rate_limit_frame())
        queued = publish(lobby, b"b")
        await timers.advance(999)

        assert len(errors) == 1
        assert isinstance(errors[0], ServerError)
        assert errors[0].type == "RateLimitError"
        socket.send.assert_not_called()

        await timers.advance(1)
        await queued

        # The resend goes out packed in one frame.
        assert socket.send.call_count == 1
        assert socket.sent_commands() == [
            "@SUB\n$4\nchat\n",
            "@PRES_SUB\n$4\nchat\n",
            "@PUB\n$5\nlobby\n$11\ngenerated-1\n$1\na\n",
            "@PUB\n$5\nlobby\n$11\ngenerated-2\n$1\nb\n",
        ]

    # end method test_pauses_then_resends_recent_subscriptions_before_recent_publishes

    async def test_does_not_resend_a_publish_the_server_refused_for_its_size(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)
        chat = setup.channel.segment("chat")
        await chat.publish(b"big", message_id="too-big")
        await chat.publish(b"ok", message_id="fits")
        socket = sockets[-1]
        socket.send.reset_mock()

        socket.receive(
            error_frame(
                "MessageSizeLimitError",
                "Message size limit exceeded; payload size = 3 bytes; "
                "size limit = 1 KB",
                "PUB",
                "$7\ntoo-big\n",
            )
        )
        socket.receive(rate_limit_frame())
        await timers.advance(1_000)

        assert socket.sent_frames() == ["@PUB\n$4\nchat\n$4\nfits\n$2\nok\n"]
        assert len(errors) == 2
        refused = errors[0]
        assert isinstance(refused, ServerError)
        assert (refused.type, refused.sub_type, refused.resource) == (
            "MessageSizeLimitError",
            "PUB",
            "too-big",
        )

    # end method test_does_not_resend_a_publish_the_server_refused_for_its_size

    # R2
    async def test_resends_a_command_sent_exactly_2000_ms_before_the_limit_not_2001(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        setup.channel.segment("early").subscribe()
        await setup.channel.segment("chat").publish(b"old")
        setup.clocks.monotonic += 1
        setup.channel.segment("edge").subscribe()
        await setup.channel.segment("chat").publish(b"edge")
        setup.clocks.monotonic += 2_000
        socket.send.reset_mock()

        socket.receive(rate_limit_frame())
        await timers.advance(1_000)

        assert socket.sent_commands() == [
            "@SUB\n$4\nedge\n",
            "@PUB\n$4\nchat\n$11\ngenerated-2\n$4\nedge\n",
        ]

    # end method test_resends_a_command_sent_exactly_2000_ms_before_the_limit_not_2001

    # R4
    async def test_resends_a_publish_byte_for_byte_with_its_original_id_and_only_once(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        await setup.channel.segment("chat").publish(b"x", message_id="original-id")
        original = socket.send.call_args_list[0].args[0]
        socket.send.reset_mock()

        socket.receive(rate_limit_frame())
        await timers.advance(1_000)

        assert [call.args[0] for call in socket.send.call_args_list] == [original]

        socket.send.reset_mock()
        socket.receive(rate_limit_frame())
        await timers.advance(31_000)

        socket.send.assert_not_called()

    # end method test_resends_a_publish_byte_for_byte_with_its_original_id_and_only_once

    # R6
    async def test_sends_one_command_with_the_final_state_for_a_toggle_while_paused(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        sockets[-1].receive(rate_limit_frame())

        setup.channel.segment("chat").subscribe().cancel()
        setup.channel.segment("chat").subscribe()
        setup.channel.segment("lobby").subscribe().cancel()
        await timers.advance(1_000)

        # The lobby nets out to never subscribed: UNSUB is its final state.
        assert sockets[-1].sent_commands() == [
            "@SUB\n$4\nchat\n",
            "@UNSUB\n$5\nlobby\n",
        ]

    # end method test_sends_one_command_with_the_final_state_for_a_toggle_while_paused

    # R7
    async def test_backs_off_on_consecutive_limits_and_starts_over_after_quiet(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup.clocks.random_value = 1
        socket = sockets[-1]
        setup.channel.segment("chat").subscribe()

        # 1 000 ms plus the reconnect delay for the streak index, which is
        # capped at 30 000 ms. The seventh limit is the first to reach the cap,
        # and the eighth stays there.
        pauses_ms = [1_500, 2_000, 3_000, 5_000, 9_000, 17_000, 31_000, 31_000]

        for pause_ms in pauses_ms:
            socket.send.reset_mock()
            socket.receive(rate_limit_frame())
            await timers.advance(pause_ms - 1)
            socket.send.assert_not_called()

            await timers.advance(1)
            assert socket.sent_frames() == ["@SUB\n$4\nchat\n"]

        # Past the last pause and its suspect window, the streak starts over.
        setup.clocks.monotonic += 40_000
        setup.channel.segment("lobby").subscribe()
        socket.send.reset_mock()
        socket.receive(rate_limit_frame())
        await timers.advance(1_499)
        socket.send.assert_not_called()

        await timers.advance(1)
        assert socket.sent_frames() == ["@SUB\n$5\nlobby\n"]

    # end method test_backs_off_on_consecutive_limits_and_starts_over_after_quiet

    async def test_withdraws_a_queued_publish_when_its_caller_is_cancelled(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        socket.receive(rate_limit_frame())

        pending = publish(setup.channel.segment("chat"), b"x")
        await flush()
        pending.cancel()

        assert isinstance(await failure_of(pending), asyncio.CancelledError)
        await timers.advance(1_000)
        socket.send.assert_not_called()

    # end method test_withdraws_a_queued_publish_when_its_caller_is_cancelled

    async def test_rejects_queued_publishes_when_the_channel_closes(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        sockets[-1].receive(rate_limit_frame())
        pending = publish(setup.channel.segment("chat"), b"x")
        await flush()

        await setup.channel.close()

        error = await failure_of(pending)
        assert isinstance(error, CelerisConnectionError)
        assert (error.code, str(error)) == (
            "Cancelled",
            "Channel closed before the publish was sent.",
        )

    # end method test_rejects_queued_publishes_when_the_channel_closes

    async def test_never_sends_a_change_ahead_of_an_earlier_publish_to_its_segment(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        sockets[-1].receive(rate_limit_frame())
        chat = setup.channel.segment("chat")

        subscription = chat.subscribe()
        published = publish(chat, b"x")
        await flush()
        subscription.cancel()
        await timers.advance(1_000)
        await published

        # The commands for one segment keep their call order.
        assert sockets[-1].sent_commands() == [
            "@PUB\n$4\nchat\n$11\ngenerated-1\n$1\nx\n",
            "@UNSUB\n$4\nchat\n",
        ]

    # end method test_never_sends_a_change_ahead_of_an_earlier_publish_to_its_segment

    # R9
    async def test_resends_at_the_eighth_limit_and_drops_publishes_from_the_ninth(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        setup.channel.segment("chat").subscribe()

        for _ in range(7):
            socket.receive(rate_limit_frame())
            await timers.advance(31_000)

        await setup.channel.segment("lobby").publish(b"x")

        # The eighth limit in a row still resends both kinds.
        socket.send.reset_mock()
        socket.receive(rate_limit_frame())
        await timers.advance(1_000)
        assert socket.sent_commands() == [
            "@SUB\n$4\nchat\n",
            "@PUB\n$5\nlobby\n$11\ngenerated-1\n$1\nx\n",
        ]

        await setup.channel.segment("lobby").publish(b"y")

        # The ninth is a quota: nothing is resent, the publishes are dropped,
        # and the subscription waits for the probe.
        socket.send.reset_mock()
        socket.receive(rate_limit_frame())
        await timers.advance(59_999)
        socket.send.assert_not_called()

        await timers.advance(1)
        assert socket.sent_frames() == ["@SUB\n$4\nchat\n"]

        await timers.advance(31_000)
        assert socket.sent_frames() == ["@SUB\n$4\nchat\n"]

    # end method test_resends_at_the_eighth_limit_and_drops_publishes_from_the_ninth

    # R10
    async def test_resends_dropped_subscriptions_on_a_doubling_probe_up_to_one_hour(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        setup.channel.segment("chat").subscribe()
        await exhaust_rate_limit(socket, timers)

        probe_delays_ms = [
            60_000,
            120_000,
            240_000,
            480_000,
            960_000,
            1_920_000,
            3_600_000,
            3_600_000,
        ]

        for delay_ms in probe_delays_ms:
            socket.send.reset_mock()
            socket.receive(rate_limit_frame())
            await timers.advance(delay_ms - 1)
            socket.send.assert_not_called()

            await timers.advance(1)
            assert socket.sent_frames() == ["@SUB\n$4\nchat\n"]

    # end method test_resends_dropped_subscriptions_on_a_doubling_probe_up_to_one_hour

    # R11
    async def test_resends_normally_again_once_commands_go_a_window_without_a_limit(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        setup.channel.segment("chat").subscribe()
        await exhaust_rate_limit(socket, timers)
        socket.receive(rate_limit_frame())
        await timers.advance(60_000)

        setup.clocks.monotonic += 3_000
        setup.channel.segment("lobby").subscribe()
        socket.send.reset_mock()
        socket.receive(rate_limit_frame())
        await timers.advance(1_000)

        assert socket.sent_frames() == ["@SUB\n$5\nlobby\n"]

    # end method test_resends_normally_again_once_commands_go_a_window_without_a_limit

    # R12
    async def test_keeps_probing_across_a_reconnect_instead_of_starting_over(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup.channel.segment("chat").subscribe()
        await exhaust_rate_limit(sockets[-1], timers)
        sockets[-1].receive(rate_limit_frame())

        sockets[-1].disconnect()
        await timers.advance(0)
        await flush()
        restored = sockets[-1]
        restored.open()
        await flush()
        assert restored.sent_frames() == ["@SUB\n$4\nchat\n"]

        restored.send.reset_mock()
        restored.receive(rate_limit_frame())
        await timers.advance(119_999)
        restored.send.assert_not_called()

        await timers.advance(1)
        assert restored.sent_frames() == ["@SUB\n$4\nchat\n"]

    # end method test_keeps_probing_across_a_reconnect_instead_of_starting_over

    async def test_holds_a_change_only_behind_publishes_queued_before_it(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        sockets[-1].receive(rate_limit_frame())
        chat = setup.channel.segment("chat")

        first = publish(chat, b"1")
        await flush()
        chat.subscribe()
        second = publish(chat, b"2")
        await flush()
        await timers.advance(1_000)
        await asyncio.gather(first, second)

        assert sockets[-1].sent_commands() == [
            "@PUB\n$4\nchat\n$11\ngenerated-1\n$1\n1\n",
            "@SUB\n$4\nchat\n",
            "@PUB\n$4\nchat\n$11\ngenerated-2\n$1\n2\n",
        ]

    # end method test_holds_a_change_only_behind_publishes_queued_before_it

    # R8
    async def test_counts_one_episode_when_several_frames_report_the_same_burst(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        setup.channel.segment("chat").subscribe()

        # Eight episodes, each reported through two limit frames: still eight
        # resend rounds, not a give-up at four.
        for _ in range(8):
            socket.send.reset_mock()
            socket.receive(rate_limit_frame())
            socket.receive(rate_limit_frame())
            await timers.advance(1_000)
            assert socket.sent_frames() == ["@SUB\n$4\nchat\n"]

        socket.send.reset_mock()
        socket.receive(rate_limit_frame())
        await timers.advance(59_999)
        socket.send.assert_not_called()

        await timers.advance(1)
        assert socket.sent_frames() == ["@SUB\n$4\nchat\n"]

    # end method test_counts_one_episode_when_several_frames_report_the_same_burst

    # R15
    async def test_treats_a_late_report_while_probing_as_the_quota_still_exhausted(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        setup.channel.segment("chat").subscribe()
        await exhaust_rate_limit(socket, timers)
        socket.receive(rate_limit_frame())
        await timers.advance(60_000)
        assert socket.sent_frames()[-1] == "@SUB\n$4\nchat\n"

        # The dropped probe's report lands past the suspect window but far
        # inside the confirmation span: probing continues, doubled.
        setup.clocks.monotonic += 2_500
        socket.send.reset_mock()
        socket.receive(rate_limit_frame())
        await timers.advance(119_999)
        socket.send.assert_not_called()

        await timers.advance(1)
        assert socket.sent_frames() == ["@SUB\n$4\nchat\n"]

    # end method test_treats_a_late_report_while_probing_as_the_quota_still_exhausted

    async def test_ends_probing_when_a_limit_arrives_long_after_accepted_traffic(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        setup.channel.segment("chat").subscribe()
        await exhaust_rate_limit(socket, timers)
        socket.receive(rate_limit_frame())
        await timers.advance(60_000)

        # The probe's frames were accepted; a limit far later is a new burst,
        # handled with normal resend rounds again.
        setup.clocks.monotonic += 40_000
        socket.receive(rate_limit_frame())
        setup.channel.segment("lobby").subscribe()
        socket.send.reset_mock()
        await timers.advance(1_000)
        assert socket.sent_frames() == ["@SUB\n$5\nlobby\n"]

        socket.receive(rate_limit_frame())
        socket.send.reset_mock()
        await timers.advance(1_000)
        assert socket.sent_frames() == ["@SUB\n$5\nlobby\n"]

    # end method test_ends_probing_when_a_limit_arrives_long_after_accepted_traffic

    async def test_counts_a_sent_presence_query_as_proof_the_quota_returned(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        setup.channel.segment("chat").subscribe()
        await exhaust_rate_limit(socket, timers)
        socket.receive(rate_limit_frame())
        await timers.advance(1_000)

        query = asyncio.ensure_future(
            setup.channel.segment("chat").presence_list(page=1, per_page=25)
        )
        await flush()
        setup.clocks.monotonic += 2_500
        socket.send.reset_mock()
        setup.channel.segment("lobby").subscribe()

        assert socket.sent_commands() == ["@SUB\n$5\nlobby\n", "@SUB\n$4\nchat\n"]
        query.cancel()
        await failure_of(query)

    # end method test_counts_a_sent_presence_query_as_proof_the_quota_returned

    # R5
    async def test_resends_at_most_the_last_64_publishes(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        socket = sockets[-1]
        lobby = setup.channel.segment("lobby")

        for index in range(1, 66):
            await lobby.publish(str(index).encode())

        socket.send.reset_mock()
        socket.receive(rate_limit_frame())
        await timers.advance(1_000)

        assert socket.sent_commands() == [
            publish_frame("lobby", f"generated-{index}", str(index))
            for index in range(2, 66)
        ]

    # end method test_resends_at_most_the_last_64_publishes

    # R13
    async def test_rejects_a_presence_query_while_sending_is_paused(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        sockets[-1].receive(rate_limit_frame())

        error = await failure_of(
            asyncio.ensure_future(
                setup.channel.segment("chat").presence_list(page=1, per_page=25)
            )
        )

        assert isinstance(error, CelerisConnectionError)
        assert (error.code, str(error)) == (
            "Backpressure",
            "Sending is paused after a rate limit; try again in a moment.",
        )

    # end method test_rejects_a_presence_query_while_sending_is_paused

    # R14
    async def test_resends_subscriptions_restored_on_reconnect_when_a_limit_follows(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup.channel.segment("chat").subscribe()
        sockets[-1].disconnect()
        await timers.advance(0)
        await flush()
        restored = sockets[-1]
        restored.open()
        await flush()
        restored.send.reset_mock()

        restored.receive(rate_limit_frame())
        await timers.advance(1_000)

        assert restored.sent_frames() == ["@SUB\n$4\nchat\n"]
        assert setup.channel.state == "connected"

    # end method test_resends_subscriptions_restored_on_reconnect_when_a_limit_follows

    async def test_replaces_the_socket_when_a_subscription_write_fails(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)
        failing = sockets[-1]
        failing.send.side_effect = RuntimeError("synthetic-secret")

        setup.channel.segment("chat").subscribe()

        assert setup.channel.state == "reconnecting"
        failing.close.assert_called()

        await timers.advance(0)
        await flush()
        sockets[-1].open()
        await flush()

        assert setup.channel.state == "connected"
        assert sockets[-1].sent_frames() == ["@SUB\n$4\nchat\n"]
        assert errors == []

    # end method test_replaces_the_socket_when_a_subscription_write_fails


# end class TestRateLimitRecovery


# Holds the fake writer full: any send is refused as backpressure.
FULL_BUFFER = 2 * 1024 * 1024


def publish_frame(segment_id: str, message_id: str, body: str) -> str:
    return (
        f"@PUB\n${len(segment_id)}\n{segment_id}\n${len(message_id)}\n{message_id}"
        f"\n${len(body)}\n{body}\n"
    )


# end function publish_frame


async def start_reconnect_attempt(
    sockets: list[FakeWebSocket], timers: FakeTimers
) -> FakeWebSocket:
    """Runs the scheduled attempt: randomness is 0, so its delay is zero."""
    socket_count = len(sockets)
    await timers.advance(0)
    assert len(sockets) == socket_count + 1
    return sockets[-1]


# end function start_reconnect_attempt


async def reconnect(sockets: list[FakeWebSocket], timers: FakeTimers) -> None:
    (await start_reconnect_attempt(sockets, timers)).open()
    await flush()


# end function reconnect


class TestPublishesAcrossAReconnect:
    """QUEUE-01: a publish not yet given to a socket waits for the next one."""

    async def test_queues_a_publish_while_reconnecting_and_sends_it_after_reconnect(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        sockets[-1].disconnect()
        assert setup.channel.state == "reconnecting"

        published = publish(setup.channel.segment("chat"), b"x")
        await flush()
        assert not published.done()

        await reconnect(sockets, timers)
        await published
        assert setup.channel.state == "connected"
        assert sockets[-1].sent_frames() == [publish_frame("chat", "generated-1", "x")]

    # end method test_queues_a_publish_while_reconnecting_and_sends_it_after_reconnect

    async def test_sends_publishes_waiting_behind_a_full_writer_in_order_on_reconnect(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        sockets[-1].buffered_amount = FULL_BUFFER
        chat = setup.channel.segment("chat")
        published = [publish(chat, body) for body in (b"a", b"b", b"c")]
        await flush()

        sockets[-1].disconnect()
        await reconnect(sockets, timers)
        await asyncio.gather(*published)

        assert sockets[-1].sent_commands() == [
            publish_frame("chat", "generated-1", "a"),
            publish_frame("chat", "generated-2", "b"),
            publish_frame("chat", "generated-3", "c"),
        ]

    # end method test_sends_publishes_waiting_behind_a_full_writer_in_order_on_reconnect

    async def test_restores_every_subscription_before_any_queued_publish(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup.channel.segment("chat").subscribe()
        setup.channel.segment("news").subscribe()
        setup.channel.segment("lobby").subscribe_presence()
        await flush()

        # Queued before the drop, to a segment the restoration subscribes.
        sockets[-1].buffered_amount = FULL_BUFFER
        before_drop = publish(setup.channel.segment("chat"), b"a")
        await flush()
        sockets[-1].disconnect()
        during_outage = publish(setup.channel.segment("news"), b"b")

        await reconnect(sockets, timers)
        await asyncio.gather(before_drop, during_outage)

        assert sockets[-1].sent_commands() == [
            "@SUB\n$4\nchat\n",
            "@SUB\n$4\nnews\n",
            "@PRES_SUB\n$5\nlobby\n",
            publish_frame("chat", "generated-1", "a"),
            publish_frame("news", "generated-2", "b"),
        ]

    # end method test_restores_every_subscription_before_any_queued_publish

    async def test_refuses_a_publish_while_reconnecting_with_backpressure_when_full(
        self, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup = await establish(
            create_test_channel(timers, publish_queue_size=1), sockets
        )
        sockets[-1].disconnect()
        chat = setup.channel.segment("chat")
        queued = publish(chat, b"a")
        await flush()

        error = await failure_of(publish(chat, b"b"))
        assert isinstance(error, CelerisConnectionError)
        assert (error.code, str(error)) == (
            "Backpressure",
            "The publish queue is full (size 1). Retry once some publishes have "
            "gone out.",
        )

        await reconnect(sockets, timers)
        await queued
        assert sockets[-1].sent_frames() == [publish_frame("chat", "generated-1", "a")]

    # end method test_refuses_a_publish_while_reconnecting_with_backpressure_when_full

    async def test_keeps_the_queue_through_a_failed_attempt_and_sends_it_on_the_next(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        sockets[-1].disconnect()
        published = publish(setup.channel.segment("chat"), b"x")

        (await start_reconnect_attempt(sockets, timers)).fail()
        await flush()
        assert setup.channel.state == "reconnecting"
        assert not published.done()

        await reconnect(sockets, timers)
        await published
        assert sockets[-1].sent_frames() == [publish_frame("chat", "generated-1", "x")]

    # end method test_keeps_the_queue_through_a_failed_attempt_and_sends_it_on_the_next

    async def test_rejects_each_queued_publish_with_the_terminal_error(
        self, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup = await establish(
            create_test_channel(timers, maximum_reconnect_attempts=1), sockets
        )
        errors: list[ChannelError] = []
        setup.channel.events().on_error(errors.append)
        sockets[-1].disconnect()
        chat = setup.channel.segment("chat")
        published = [publish(chat, body) for body in (b"a", b"b")]

        (await start_reconnect_attempt(sockets, timers)).fail()
        await flush()

        assert setup.channel.state == "failed"
        (error,) = errors
        assert isinstance(error, CelerisConnectionError)
        assert error.code == "Transport"

        for pending in published:
            assert await failure_of(pending) is error

    # end method test_rejects_each_queued_publish_with_the_terminal_error

    async def test_rejects_queued_publishes_with_cancelled_on_close_while_reconnecting(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket]
    ) -> None:
        sockets[-1].disconnect()
        published = publish(setup.channel.segment("chat"), b"x")
        await flush()

        await setup.channel.close()

        error = await failure_of(published)
        assert isinstance(error, CelerisConnectionError)
        assert (error.code, str(error)) == (
            "Cancelled",
            "Channel closed before the publish was sent.",
        )

    # end method test_rejects_queued_publishes_with_cancelled_on_close_while_reconnecting

    async def test_starts_an_explicit_connect_after_failed_with_an_empty_queue(
        self, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        setup = await establish(
            create_test_channel(timers, maximum_reconnect_attempts=1), sockets
        )
        sockets[-1].disconnect()
        published = publish(setup.channel.segment("chat"), b"x")

        (await start_reconnect_attempt(sockets, timers)).fail()
        await flush()
        assert isinstance(await failure_of(published), CelerisConnectionError)
        assert setup.channel.state == "failed"

        await establish(setup, sockets)
        await timers.advance(1_000)

        assert sockets[-1].sent_frames() == []

    # end method test_starts_an_explicit_connect_after_failed_with_an_empty_queue

    async def test_never_resends_a_publish_the_previous_socket_was_given(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        await setup.channel.segment("chat").publish(b"x")
        assert sockets[-1].sent_frames() == [publish_frame("chat", "generated-1", "x")]

        sockets[-1].disconnect()
        await reconnect(sockets, timers)
        await timers.advance(5_000)

        assert sockets[-1].sent_frames() == []

    # end method test_never_resends_a_publish_the_previous_socket_was_given

    async def test_withdraws_a_publish_queued_while_reconnecting_when_cancelled(
        self, setup: ChannelSetup, sockets: list[FakeWebSocket], timers: FakeTimers
    ) -> None:
        sockets[-1].disconnect()
        published = publish(setup.channel.segment("chat"), b"x")
        await flush()

        published.cancel()

        assert isinstance(await failure_of(published), asyncio.CancelledError)
        await reconnect(sockets, timers)
        assert sockets[-1].sent_frames() == []

    # end method test_withdraws_a_publish_queued_while_reconnecting_when_cancelled


# end class TestPublishesAcrossAReconnect
