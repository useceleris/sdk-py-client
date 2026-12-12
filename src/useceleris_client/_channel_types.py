import asyncio
import inspect
from collections.abc import Callable
from dataclasses import dataclass
from typing import Generic, Literal, TypeAlias

from typing_extensions import ParamSpec

from useceleris_client._credential_types import CredentialProvider
from useceleris_client._errors import (
    CelerisConnectionError,
    ConfigurationError,
    ProtocolError,
    ServerError,
)
from useceleris_client._messages import PresenceConnection
from useceleris_client._timers import Timers

ChannelError: TypeAlias = (
    ConfigurationError | CelerisConnectionError | ProtocolError | ServerError
)

ChannelState: TypeAlias = Literal[
    "idle", "connecting", "connected", "reconnecting", "failed", "closing", "closed"
]


@dataclass(frozen=True)
class MessageMetadata:
    token_reference: str
    segment_id: str
    # Always present: the publisher's or the server's (REV-01).
    message_id: str
    timestamp: int


# end class MessageMetadata


# Payload first so decoding composes; everything else arrives beside it.
MessageListener: TypeAlias = Callable[[bytes, MessageMetadata], None]


@dataclass(frozen=True)
class ServerNotice:
    timestamp: int
    payload: bytes


# end class ServerNotice


@dataclass(frozen=True)
class PresencePage:
    segment_id: str
    total: int
    per_page: int
    current_page: int
    # from_ > to is possible: raw metadata is preserved.
    from_: int
    to: int
    connections: tuple[PresenceConnection, ...]


# end class PresencePage


@dataclass(frozen=True)
class PresenceEvent:
    """One connection joining or leaving one segment (PRES-01). Delivered only
    where subscribe_presence() is held, because the server fans these out to
    presence subscribers alone."""

    segment_id: str
    token_reference: str
    connection_id: str
    # False when the connection left.
    joined: bool
    timestamp: int


# end class PresenceEvent


@dataclass(frozen=True)
class RecoveryEvent:
    retry_index: int
    possible_gaps: Literal[True] = True
    possible_duplicates: Literal[True] = True


# end class RecoveryEvent


class Subscription:
    """Holds one interest in a segment until cancelled."""

    def __init__(self, release: Callable[[], None]) -> None:
        self._release = release
        self._cancelled = False

    # end method __init__

    def cancel(self) -> None:
        """Idempotent."""
        if self._cancelled:
            return

        self._cancelled = True
        self._release()

    # end method cancel


# end class Subscription


Listener = ParamSpec("Listener")


class _ListenerEntry(Generic[Listener]):
    # One per registration, so a callback registered twice is two entries.
    def __init__(self, callback: Callable[Listener, object]) -> None:
        self.callback = callback

    # end method __init__


# end class _ListenerEntry


class _ListenerSet(Generic[Listener]):
    """Synchronous dispatch with no queue (DEV-01): a slow listener blocks
    dispatch rather than growing a backlog."""

    def __init__(self, contain_failure: Callable[[], None]) -> None:
        self._contain_failure = contain_failure
        self._entries: list[_ListenerEntry[Listener]] = []

    # end method __init__

    def add(self, callback: Callable[Listener, object]) -> Callable[[], None]:
        # A coroutine function's call would only create a coroutine that never
        # runs, so it is refused here rather than silently dropped.
        if not callable(callback) or inspect.iscoroutinefunction(callback):
            raise ConfigurationError(
                "Invalid listener. It must be a synchronous callable; start a task "
                "from it for asynchronous work."
            )

        entry = _ListenerEntry(callback)
        self._entries.append(entry)

        def dispose() -> None:
            if entry in self._entries:
                self._entries.remove(entry)

        # end function dispose

        return dispose

    # end method add

    def dispatch(self, *values: Listener.args, **named: Listener.kwargs) -> None:
        # A snapshot, so listeners added during dispatch wait for the next
        # event, and a membership check, so one disposed mid-dispatch is
        # skipped.
        for entry in list(self._entries):
            if entry not in self._entries:
                continue

            # CancelledError too: raised inside a synchronous callback it is
            # the callback's own failure, never a cancellation of the reader.
            try:
                outcome = entry.callback(*values, **named)
            except (Exception, asyncio.CancelledError):
                self._contain_failure()
                continue

            # A coroutine handed back would never run: it fails like a raising
            # listener, and is closed so it is not reported as never awaited.
            if inspect.iscoroutine(outcome):
                outcome.close()
                self._contain_failure()

    # end method dispatch


# end class _ListenerSet


class ChannelEventHandler:
    """Channel-level events. Each registration returns a disposer that removes
    exactly that listener."""

    def __init__(
        self,
        state_listeners: _ListenerSet[[ChannelState]],
        recovery_listeners: _ListenerSet[[RecoveryEvent]],
        notice_listeners: _ListenerSet[[ServerNotice]],
        error_listeners: _ListenerSet[[ChannelError]],
        message_listeners: _ListenerSet[[bytes, MessageMetadata]],
    ) -> None:
        self._state_listeners = state_listeners
        self._recovery_listeners = recovery_listeners
        self._notice_listeners = notice_listeners
        self._error_listeners = error_listeners
        self._message_listeners = message_listeners

    # end method __init__

    def on_state_change(
        self, listener: Callable[[ChannelState], None]
    ) -> Callable[[], None]:
        return self._state_listeners.add(listener)

    # end method on_state_change

    def on_recovery(
        self, listener: Callable[[RecoveryEvent], None]
    ) -> Callable[[], None]:
        return self._recovery_listeners.add(listener)

    # end method on_recovery

    def on_notice(self, listener: Callable[[ServerNotice], None]) -> Callable[[], None]:
        return self._notice_listeners.add(listener)

    # end method on_notice

    def on_error(self, listener: Callable[[ChannelError], None]) -> Callable[[], None]:
        return self._error_listeners.add(listener)

    # end method on_error

    def on_message(self, listener: MessageListener) -> Callable[[], None]:
        return self._message_listeners.add(listener)

    # end method on_message


# end class ChannelEventHandler


@dataclass(frozen=True)
class ChannelInternals:
    base_url: str
    app_id: str
    channel_reference: str
    allow_insecure_loopback: bool
    connect_timeout_ms: int
    reconnect_timeout_ms: int
    presence_query_timeout_ms: int
    publish_queue_size: int
    deduplication_window_size: int
    maximum_reconnect_attempts: int
    credential_provider: CredentialProvider
    clock: Callable[[], float]
    wall_clock: Callable[[], int]
    random: Callable[[], float]
    generate_message_id: Callable[[], str]
    timers: Timers


# end class ChannelInternals


class _DedupWindow:
    def __init__(self, window_size: int) -> None:
        self._window_size = window_size
        # Insertion-ordered, so the first key is the oldest.
        self._identifiers: dict[str, None] = {}

    # end method __init__

    def record_if_new(self, identifier: str) -> bool:
        """False for an identifier already in the window. A new one is
        recorded, evicting the oldest once the window is full."""
        if identifier in self._identifiers:
            return False

        self._identifiers[identifier] = None

        if len(self._identifiers) > self._window_size:
            del self._identifiers[next(iter(self._identifiers))]

        return True

    # end method record_if_new

    def clear(self) -> None:
        self._identifiers.clear()

    # end method clear


# end class _DedupWindow
