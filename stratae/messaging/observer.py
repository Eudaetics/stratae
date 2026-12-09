"""Register receivers for events, and run them when an event is emitted."""

from collections.abc import Awaitable, Callable, Mapping
from functools import partial
from typing import Any

from stratae.callables import awaitable, is_async_callable
from stratae.messaging.delivery import AnyDelivery, Local
from stratae.messaging.dispatch import (
    ASYNC_DISPATCHERS,
    SYNC_DISPATCHERS,
    AsyncDispatcher,
    Dispatcher,
    dispatcher_for,
)
from stratae.messaging.event import Event, Immediate, Named, Pattern
from stratae.messaging.handling import AsyncHandles, Handles
from stratae.messaging.registry import Registry


class BaseEvents[Result, D]:
    """What {py:class}`Events` and {py:class}`AsyncEvents` share."""

    __slots__ = ("_dispatchers", "_registry")

    _default_dispatchers: Mapping[type, D]

    def __init__(self, *, dispatchers: Mapping[type, D] | None = None) -> None:
        """Make an empty set of receivers."""
        self._dispatchers = self._default_dispatchers if dispatchers is None else dispatchers
        self._registry = Registry[AnyDelivery, Callable[..., Result]]()

    def remove(self, event: Named, delivery: AnyDelivery, /) -> None:
        """Remove the delivery from the event, doing nothing if it isn't registered."""
        self._registry.unregister(event, delivery)

    def handlers(self, event: Named, /) -> tuple[AnyDelivery, ...]:
        """Return the deliveries registered for the event."""
        return tuple(self._registry.calls(event))

    def _dispatcher(self, event: Named, /) -> D:
        """Return the event's dispatcher, refusing an event that isn't immediate."""
        mode = event.pattern.mode
        if type(mode) is not Immediate:
            raise TypeError(_NOT_IMMEDIATE.format(event.name, mode.label))
        return dispatcher_for(self._dispatchers, event, event.pattern)


class Events(BaseEvents[object, Dispatcher]):
    """Receivers registered for events, run synchronously when an event is emitted."""

    __slots__ = ()

    _default_dispatchers = SYNC_DISPATCHERS

    def handle[E: Named](self, event: E, /) -> Handles[E]:
        """Return a decorator that registers a function for the event."""
        self._dispatcher(event)
        return Handles(event, partial(self._register, event))

    def emit[Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], payload: Payload, /
    ) -> Result:
        """Run every receiver registered for the event, as its pattern says."""
        dispatch = self._dispatcher(event)
        return dispatch(event, self._registry.calls(event), payload)

    def _register(self, event: Named, fn: Callable[..., object], /) -> None:
        """Register the function as a local delivery, refusing an async one."""
        if is_async_callable(fn):
            raise TypeError(_ASYNC.format(fn))
        self._registry.register(event, Local(fn), fn)


class AsyncEvents(BaseEvents[Awaitable[object], AsyncDispatcher]):
    """Receivers registered for events, awaited when an event is emitted."""

    __slots__ = ()

    _default_dispatchers = ASYNC_DISPATCHERS

    def handle[E: Named](self, event: E, /) -> AsyncHandles[E]:
        """Return a decorator that registers a sync or async function for the event."""
        self._dispatcher(event)
        return AsyncHandles(event, partial(self._register, event))

    async def emit[Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], payload: Payload, /
    ) -> Result:
        """Await every receiver registered for the event, as its pattern says."""
        dispatch = self._dispatcher(event)
        return await dispatch(event, self._registry.calls(event), payload)

    def _register(self, event: Named, fn: Callable[..., object], /) -> None:
        """Register the function as a local delivery, with an awaitable call if it's sync."""
        self._registry.register(event, Local(fn), awaitable(fn))


_NOT_IMMEDIATE = "Events and AsyncEvents deliver immediate events only, and {!r} is {}"
_ASYNC = "Events runs functions synchronously and can't await {!r}; use AsyncEvents"
