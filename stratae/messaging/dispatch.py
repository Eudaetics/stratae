"""Run an event's calls and combine their results."""

import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Protocol

from stratae.messaging.errors import MultipleRespondersError, NoResponderError
from stratae.messaging.event import Named, PubSub, Request

type OnFailure = Callable[[Named, Callable[..., object], Exception], None]
"""Told of each call that raised while a pub/sub event was dispatched."""

_logger = logging.getLogger("stratae.messaging")


def log_failures(event: Named, fn: Callable[..., object], error: Exception, /) -> None:
    """Log a function's failure at `ERROR`, with its traceback."""
    _logger.error("%r failed handling %r", fn, event.name, exc_info=error)


class Dispatcher(Protocol):
    """Runs an event's calls and returns what the emit returns."""

    def __call__(
        self, event: Named, calls: Mapping[Callable[..., object], Callable[[], Any]], /
    ) -> Any:
        """Run the calls."""
        ...


class AsyncDispatcher(Protocol):
    """Awaits an event's calls and returns what the emit returns."""

    def __call__(
        self, event: Named, calls: Mapping[Callable[..., object], Callable[[], Awaitable[Any]]], /
    ) -> Awaitable[Any]:
        """Await the calls."""
        ...


@dataclass(frozen=True, slots=True)
class FanOut:
    """Runs every call in order, reporting each failure as it happens, and returns nothing."""

    on_failure: OnFailure = log_failures
    """Told of each call that raised."""

    def __call__(
        self, event: Named, calls: Mapping[Callable[..., object], Callable[[], object]], /
    ) -> None:
        """Run every call in order."""
        for fn, call in calls.items():
            try:
                call()
            except Exception as error:
                _report(self.on_failure, event, fn, error)


@dataclass(frozen=True, slots=True)
class AsyncFanOut:
    """Awaits every call in order, reporting each failure as it happens, and returns nothing."""

    on_failure: OnFailure = log_failures
    """Told of each call that raised."""

    async def __call__(
        self,
        event: Named,
        calls: Mapping[Callable[..., object], Callable[[], Awaitable[object]]],
        /,
    ) -> None:
        """Await every call in order, each before starting the next."""
        for fn, call in calls.items():
            try:
                await call()
            except Exception as error:
                _report(self.on_failure, event, fn, error)


def respond[R](event: Named, calls: Mapping[Callable[..., object], Callable[[], R]], /) -> R:
    """Run the one call and return its reply."""
    return _responder(event, calls)()


async def respond_async[R](
    event: Named, calls: Mapping[Callable[..., object], Callable[[], Awaitable[R]]], /
) -> R:
    """Await the one call and return its reply."""
    return await _responder(event, calls)()


def dispatcher_for[D](dispatchers: Mapping[type, D], event: Named, pattern: object, /) -> D:
    """Return the dispatcher for the pattern's exact type."""
    try:
        return dispatchers[type(pattern)]
    except KeyError:
        raise TypeError(_NO_DISPATCHER.format(type(pattern).__name__, event.name)) from None


def _report(
    on_failure: OnFailure, event: Named, fn: Callable[..., object], error: Exception, /
) -> None:
    """Tell `on_failure` of the failure, logging an error it raises against it."""
    try:
        on_failure(event, fn, error)
    except Exception as failed:
        log_failures(event, on_failure, failed)


def _responder[C](event: Named, calls: Mapping[Callable[..., object], C], /) -> C:
    """Return the one responder, refusing none or several."""
    if len(calls) == 1:
        return next(iter(calls.values()))
    if not calls:
        raise NoResponderError(_NO_RESPONDER.format(event.name))
    raise MultipleRespondersError(_RESPONDERS.format(event.name, len(calls)))


SYNC_DISPATCHERS: Mapping[type, Dispatcher] = MappingProxyType({PubSub: FanOut(), Request: respond})
"""The built-in dispatchers, by pattern type."""

ASYNC_DISPATCHERS: Mapping[type, AsyncDispatcher] = MappingProxyType(
    {PubSub: AsyncFanOut(), Request: respond_async}
)
"""The built-in async dispatchers, by pattern type."""

_NO_RESPONDER = "no responder attached to request {!r}"
_RESPONDERS = "request {!r} has {} responders; exactly one is required"
_NO_DISPATCHER = "no dispatcher for {!r} events like {!r}; give one in dispatchers="
