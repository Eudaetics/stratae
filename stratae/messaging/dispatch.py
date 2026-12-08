"""Run an event's calls and combine their results."""

from collections.abc import Awaitable, Callable, Mapping
from types import MappingProxyType
from typing import Any, Protocol

from stratae.messaging.errors import MultipleRespondersError, NoResponderError
from stratae.messaging.event import Named, PubSub, Request


class Dispatcher(Protocol):
    """Runs an event's calls and returns what the emit returns."""

    def __call__[K](self, event: Named, calls: Mapping[K, Callable[[], Any]], /) -> Any:
        """Run the calls."""
        ...


class AsyncDispatcher(Protocol):
    """Awaits an event's calls and returns what the emit returns."""

    def __call__[K](
        self, event: Named, calls: Mapping[K, Callable[[], Awaitable[Any]]], /
    ) -> Awaitable[Any]:
        """Await the calls."""
        ...


def fan_out[K](
    _event: Named, calls: Mapping[K, Callable[[], object]], /
) -> list[tuple[K, Exception]]:
    """Run every call in order."""
    failures: list[tuple[K, Exception]] = []
    for key, call in calls.items():
        try:
            call()
        except Exception as error:
            failures.append((key, error))
    return failures


async def fan_out_async[K](
    _event: Named, calls: Mapping[K, Callable[[], Awaitable[object]]], /
) -> list[tuple[K, Exception]]:
    """Await every call in order."""
    failures: list[tuple[K, Exception]] = []
    for key, call in calls.items():
        try:
            await call()
        except Exception as error:
            failures.append((key, error))
    return failures


def respond[K, R](event: Named, calls: Mapping[K, Callable[[], R]], /) -> R:
    """Run the one call and return its reply."""
    return _responder(event, calls)()


async def respond_async[K, R](event: Named, calls: Mapping[K, Callable[[], Awaitable[R]]], /) -> R:
    """Await the one call and return its reply."""
    return await _responder(event, calls)()


def dispatcher_for[D](dispatchers: Mapping[type, D], event: Named, pattern: object, /) -> D:
    """Return the dispatcher for the pattern's exact type."""
    try:
        return dispatchers[type(pattern)]
    except KeyError:
        raise TypeError(_NO_DISPATCHER.format(type(pattern).__name__, event.name)) from None


def _responder[K, C](event: Named, calls: Mapping[K, C], /) -> C:
    """Return the one responder, refusing none or several."""
    if len(calls) == 1:
        return next(iter(calls.values()))
    if not calls:
        raise NoResponderError(_NO_RESPONDER.format(event.name))
    raise MultipleRespondersError(_RESPONDERS.format(event.name, len(calls)))


SYNC_DISPATCHERS: Mapping[type, Dispatcher] = MappingProxyType({PubSub: fan_out, Request: respond})
"""The built-in dispatchers, by pattern type."""

ASYNC_DISPATCHERS: Mapping[type, AsyncDispatcher] = MappingProxyType(
    {PubSub: fan_out_async, Request: respond_async}
)
"""The built-in async dispatchers, by pattern type."""

_NO_RESPONDER = "no responder attached to request {!r}"
_RESPONDERS = "request {!r} has {} responders; exactly one is required"
_NO_DISPATCHER = "no dispatcher for {!r} events like {!r}; give one in dispatchers="
