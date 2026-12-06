"""
Typed decorators that register a handler for an event.

`handle(event)` returns a {py:class}`Handles` or an {py:class}`AsyncHandles`. Calling it with
a function registers the function and returns it. Each is typed by its event. An event's handler
takes the payload, and a signal's takes nothing. Either returns what the event's pattern takes.
`Handles` takes sync functions only. `AsyncHandles` takes sync or async ones.

````{example} Registering a handler
```{code-block} python
from stratae.messaging.event import pubsub
from stratae.messaging.handling import Handles

class OrderPlaced:
    pass

placed = pubsub(OrderPlaced)
registered = []

@Handles(placed, registered.append)
def notify(order: OrderPlaced) -> None:
    print("notified")

print(registered == [notify])
notify(OrderPlaced())
```
```{output}
True
notified
```
````
"""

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
        """
        Make a decorator for the event.

        :param event: The event it registers for.
        :param register: Registers the function.
        """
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
        """
        Register `fn` for the event.

        :param fn: The handler.
        :returns: `fn` itself.
        """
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
        """
        Make a decorator for the event.

        :param event: The event it registers for.
        :param register: Registers the function.
        """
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
        """
        Register `fn` for the event.

        :param fn: The handler.
        :returns: `fn` itself.
        """
        self.register(fn)
        return fn
