"""Typed decorators that register a handler for an event."""

from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import Any, overload

from stratae.messaging.event import Event, Pattern, Signal

type Register = Callable[[Callable[..., object]], None]
"""Registers a function for an event."""


@dataclass(frozen=True, slots=True, init=False)
class Handles[E]:
    """Registers a sync function for an event, and returns it."""

    event: E
    """The event it registers for."""
    register: Register
    """Registers the function."""

    def __init__(self, event: E, register: Register, /) -> None:
        """Make a decorator for the event."""
        object.__setattr__(self, "event", event)
        object.__setattr__(self, "register", register)

    @overload
    def __call__[Payload, Result](
        self: "Handles[Event[Payload, Pattern[Any, Result]]]",
        fn: Callable[[Payload], Result],
        /,
    ) -> Callable[[Payload], Result]: ...
    @overload
    def __call__[Result](
        self: "Handles[Signal[Pattern[Any, Result]]]",
        fn: Callable[[], Result],
        /,
    ) -> Callable[[], Result]: ...
    def __call__(self, fn: Callable[..., object], /) -> Callable[..., object]:
        """Register `fn` for the event."""
        self.register(fn)
        return fn


@dataclass(frozen=True, slots=True, init=False)
class AsyncHandles[E]:
    """Registers a sync or async function for an event, and returns it."""

    event: E
    """The event it registers for."""
    register: Register
    """Registers the function."""

    def __init__(self, event: E, register: Register, /) -> None:
        """Make a decorator for the event."""
        object.__setattr__(self, "event", event)
        object.__setattr__(self, "register", register)

    @overload
    def __call__[Payload, Result](
        self: "AsyncHandles[Event[Payload, Pattern[Any, Result]]]",
        fn: Callable[[Payload], Coroutine[Any, Any, Result]],
        /,
    ) -> Callable[[Payload], Coroutine[Any, Any, Result]]: ...
    @overload
    def __call__[Payload, Result](
        self: "AsyncHandles[Event[Payload, Pattern[Any, Result]]]",
        fn: Callable[[Payload], Result],
        /,
    ) -> Callable[[Payload], Result]: ...
    @overload
    def __call__[Result](
        self: "AsyncHandles[Signal[Pattern[Any, Result]]]",
        fn: Callable[[], Coroutine[Any, Any, Result]],
        /,
    ) -> Callable[[], Coroutine[Any, Any, Result]]: ...
    @overload
    def __call__[Result](
        self: "AsyncHandles[Signal[Pattern[Any, Result]]]",
        fn: Callable[[], Result],
        /,
    ) -> Callable[[], Result]: ...
    def __call__(self, fn: Callable[..., object], /) -> Callable[..., object]:
        """Register `fn` for the event."""
        self.register(fn)
        return fn
