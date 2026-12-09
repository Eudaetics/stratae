"""Register receivers for events, and run them when an event is emitted."""

from collections.abc import Awaitable, Callable, Coroutine, Mapping
from functools import partial
from typing import Any, overload

from stratae.callables import awaitable, is_async_callable
from stratae.messaging.binding import bind
from stratae.messaging.dispatch import (
    ASYNC_DISPATCHERS,
    SYNC_DISPATCHERS,
    AsyncDispatcher,
    Dispatcher,
    dispatcher_for,
)
from stratae.messaging.event import Event, Named, Pattern
from stratae.messaging.handling import AsyncHandles, Handles
from stratae.messaging.registry import Registry


class BaseEvents[Result, D]:
    """What {py:class}`Events` and {py:class}`AsyncEvents` share."""

    __slots__ = ("_dispatchers", "_registry")

    def __init__(self, *, dispatchers: Mapping[type, D]) -> None:
        """Make an empty set of receivers, dispatched by the pattern's type."""
        self._dispatchers = dispatchers
        self._registry = Registry[Callable[..., object], Callable[..., Result]]()

    def remove[Payload](
        self,
        event: Event[Payload, Pattern[Any, Any]],
        receiver: Callable[[Payload], object],
        /,
    ) -> None:
        """Remove the receiver from the event, doing nothing if it isn't registered."""
        self._registry.unregister(event, receiver)

    def handlers[Payload](
        self, event: Event[Payload, Pattern[Any, Any]], /
    ) -> tuple[Callable[[Payload], object], ...]:
        """Return the receivers registered for the event."""
        return tuple(self._registry.calls(event))


class Events(BaseEvents[object, Dispatcher]):
    """Receivers registered for events, run synchronously when an event is emitted."""

    __slots__ = ()

    def __init__(self, *, dispatchers: Mapping[type, Dispatcher] = SYNC_DISPATCHERS) -> None:
        """Make an empty set of receivers, dispatched by the pattern's type."""
        super().__init__(dispatchers=dispatchers)

    def handle[E: Named](self, event: E, /) -> Handles[E]:
        """Return a decorator that registers a function for the event."""
        dispatcher_for(self._dispatchers, event, event.pattern)
        return Handles(event, partial(self._handled, event))

    def emits[**Args, Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], /
    ) -> Callable[[Callable[Args, Payload]], Callable[Args, Result]]:
        """Return a decorator that binds a factory to the event."""
        dispatcher_for(self._dispatchers, event, event.pattern)
        return lambda factory: bind(event, self.emit, factory=factory)

    def register[Payload, Result](
        self,
        event: Event[Payload, Pattern[Any, Result]],
        receiver: Callable[[Payload], Result],
        /,
    ) -> None:
        """Register the receiver for the event."""
        dispatcher_for(self._dispatchers, event, event.pattern)
        self._handled(event, receiver)

    def emit[Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], payload: Payload, /
    ) -> Result:
        """Run every receiver registered for the event, as its pattern says."""
        dispatch = dispatcher_for(self._dispatchers, event, event.pattern)
        return dispatch(event, self._registry.calls(event), payload)

    def _handled(self, event: Named, receiver: Callable[..., object], /) -> None:
        """Register the receiver as its own call, refusing an async one."""
        if is_async_callable(receiver):
            raise TypeError(_ASYNC.format(receiver))
        self._registry.register(event, receiver, receiver)


class AsyncEvents(BaseEvents[Awaitable[object], AsyncDispatcher]):
    """Receivers registered for events, awaited when an event is emitted."""

    __slots__ = ()

    def __init__(self, *, dispatchers: Mapping[type, AsyncDispatcher] = ASYNC_DISPATCHERS) -> None:
        """Make an empty set of receivers, dispatched by the pattern's type."""
        super().__init__(dispatchers=dispatchers)

    def handle[E: Named](self, event: E, /) -> AsyncHandles[E]:
        """Return a decorator that registers a sync or async function for the event."""
        dispatcher_for(self._dispatchers, event, event.pattern)
        return AsyncHandles(event, partial(self._handled, event))

    def emits[**Args, Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], /
    ) -> Callable[
        [Callable[Args, Payload] | Callable[Args, Awaitable[Payload]]],
        Callable[Args, Coroutine[Any, Any, Result]],
    ]:
        """Return a decorator that binds a sync or async factory to the event."""
        dispatcher_for(self._dispatchers, event, event.pattern)
        return lambda factory: bind(event, self.emit, factory=factory)

    @overload
    def register[Payload, Result](
        self,
        event: Event[Payload, Pattern[Any, Result]],
        receiver: Callable[[Payload], Coroutine[Any, Any, Result]],
        /,
    ) -> None: ...
    @overload
    def register[Payload, Result](
        self,
        event: Event[Payload, Pattern[Any, Result]],
        receiver: Callable[[Payload], Result],
        /,
    ) -> None: ...
    def register[Payload](
        self,
        event: Event[Payload, Pattern[Any, Any]],
        receiver: Callable[[Payload], object],
        /,
    ) -> None:
        """Register the receiver for the event."""
        dispatcher_for(self._dispatchers, event, event.pattern)
        self._handled(event, receiver)

    async def emit[Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], payload: Payload, /
    ) -> Result:
        """Await every receiver registered for the event, as its pattern says."""
        dispatch = dispatcher_for(self._dispatchers, event, event.pattern)
        return await dispatch(event, self._registry.calls(event), payload)

    def _handled(self, event: Named, receiver: Callable[..., object], /) -> None:
        """Register the receiver, awaitable if it's sync."""
        self._registry.register(event, receiver, awaitable(receiver))


_ASYNC = "Events runs functions synchronously and can't await {!r}; use AsyncEvents"
