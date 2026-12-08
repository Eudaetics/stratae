"""Attach functions to events, and run them when an event is emitted."""

import logging
from collections.abc import Awaitable, Callable, Mapping
from functools import partial
from typing import Any, overload

from stratae.callables import awaitable, is_async_callable
from stratae.messaging.dispatch import (
    ASYNC_DISPATCHERS,
    SYNC_DISPATCHERS,
    AsyncDispatcher,
    Dispatcher,
    dispatcher_for,
)
from stratae.messaging.event import Event, Immediate, Named, Pattern, PubSub, Signal
from stratae.messaging.handling import AsyncHandles, Handles
from stratae.messaging.registry import Registry

type OnFailure = Callable[[Named, Callable[..., object], Exception], None]
"""Told of each function that raised while handling a pub/sub event."""

_logger = logging.getLogger("stratae.messaging")
_NO_PAYLOAD = object()


def log_failures(event: Named, fn: Callable[..., object], error: Exception, /) -> None:
    """Log a function's failure at `ERROR`, with its traceback."""
    _logger.error("%r failed handling %r", fn, event.name, exc_info=error)


class BaseEvents[Result, D]:
    """What {py:class}`Events` and {py:class}`AsyncEvents` share."""

    __slots__ = ("_dispatchers", "_on_failure", "_registry")

    _default_dispatchers: Mapping[type, D]

    def __init__(
        self,
        *,
        dispatchers: Mapping[type, D] | None = None,
        on_failure: OnFailure = log_failures,
    ) -> None:
        """Make an empty set of attachments."""
        self._dispatchers = self._default_dispatchers if dispatchers is None else dispatchers
        self._on_failure = on_failure
        self._registry = Registry[Callable[..., object], Callable[..., Result]]()

    def remove(self, event: Named, fn: Callable[..., object], /) -> None:
        """Detach the function from the event, doing nothing if it isn't attached."""
        self._registry.unregister(event, fn)

    def handlers(self, event: Named, /) -> tuple[Callable[..., object], ...]:
        """Return the functions attached to the event."""
        return tuple(self._registry.calls(event))

    def _dispatcher(self, event: Named, /) -> D:
        """Return the event's dispatcher, refusing an event that isn't immediate."""
        mode = event.pattern.mode
        if type(mode) is not Immediate:
            raise TypeError(_NOT_IMMEDIATE.format(event.name, mode.label))
        return dispatcher_for(self._dispatchers, event, event.pattern)

    def _calls(
        self, event: Named, payload: object, /
    ) -> Mapping[Callable[..., object], Callable[[], Result]]:
        """Return the event's calls, each bound to the payload unless it's a signal's."""
        calls = self._registry.calls(event)
        if payload is _NO_PAYLOAD:
            return calls
        return {fn: partial(call, payload) for fn, call in calls.items()}

    def _settled(self, event: Named, result: Any, /) -> object:
        """Return what the emit returns: the dispatcher's result, or nothing for pub/sub."""
        if type(event.pattern) is not PubSub:
            return result
        for fn, error in result:
            try:
                self._on_failure(event, fn, error)
            except Exception as failed:
                log_failures(event, self._on_failure, failed)
        return None


class Events(BaseEvents[object, Dispatcher]):
    """Functions attached to events, run synchronously when an event is emitted."""

    __slots__ = ()

    _default_dispatchers = SYNC_DISPATCHERS

    def handle[E: Named](self, event: E, /) -> Handles[E]:
        """Return a decorator that attaches a function to the event."""
        self._dispatcher(event)
        return Handles(event, partial(self._attach, event))

    @overload
    def emit[Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], payload: Payload, /
    ) -> Result: ...
    @overload
    def emit[Result](self, event: Signal[Pattern[Result, Any]], /) -> Result: ...
    def emit(self, event: Named, payload: object = _NO_PAYLOAD, /) -> object:
        """Run every function attached to the event, as its pattern says."""
        dispatch = self._dispatcher(event)
        return self._settled(event, dispatch(event, self._calls(event, payload)))

    def _attach(self, event: Named, fn: Callable[..., object], /) -> None:
        """Attach the function, refusing an async one."""
        if is_async_callable(fn):
            raise TypeError(_ASYNC.format(fn))
        self._registry.register(event, fn, fn)


class AsyncEvents(BaseEvents[Awaitable[object], AsyncDispatcher]):
    """Functions attached to events, awaited when an event is emitted."""

    __slots__ = ()

    _default_dispatchers = ASYNC_DISPATCHERS

    def handle[E: Named](self, event: E, /) -> AsyncHandles[E]:
        """Return a decorator that attaches a sync or async function to the event."""
        self._dispatcher(event)
        return AsyncHandles(event, partial(self._attach, event))

    @overload
    async def emit[Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], payload: Payload, /
    ) -> Result: ...
    @overload
    async def emit[Result](self, event: Signal[Pattern[Result, Any]], /) -> Result: ...
    async def emit(self, event: Named, payload: object = _NO_PAYLOAD, /) -> object:
        """Await every function attached to the event, as its pattern says."""
        dispatch = self._dispatcher(event)
        return self._settled(event, await dispatch(event, self._calls(event, payload)))

    def _attach(self, event: Named, fn: Callable[..., object], /) -> None:
        """Attach the function, as an awaitable call if it's sync."""
        self._registry.register(event, fn, awaitable(fn))


_NOT_IMMEDIATE = "Events and AsyncEvents deliver immediate events only, and {!r} is {}"
_ASYNC = "Events runs functions synchronously and can't await {!r}; use AsyncEvents"
