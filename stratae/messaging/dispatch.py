"""Run an event's calls and combine their results."""

import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from functools import partial
from types import MappingProxyType
from typing import Any, Protocol

from stratae.messaging.errors import MultipleRespondersError, NoResponderError
from stratae.messaging.event import Named, PubSub, Request
from stratae.messaging.transactions import open_transaction, require_async

type OnFailure = Callable[[Named, Callable[..., object], Exception], None]
"""Told of each receiver that raised while a pub/sub event was dispatched."""

_logger = logging.getLogger("stratae.messaging")


def log_failures(event: Named, receiver: Callable[..., object], error: Exception, /) -> None:
    """Log a receiver's failure at `ERROR`, with its traceback."""
    _logger.error(_FAILED, receiver, event.name, exc_info=error)


class Dispatcher(Protocol):
    """Runs an event's calls and returns what the emit returns."""

    def __call__[Payload](
        self,
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], Any]],
        payload: Payload,
        /,
    ) -> Any:
        """Run the calls with the payload."""
        ...


class AsyncDispatcher(Protocol):
    """Awaits an event's calls and returns what the emit returns."""

    def __call__[Payload](
        self,
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], Awaitable[Any]]],
        payload: Payload,
        /,
    ) -> Awaitable[Any]:
        """Await the calls with the payload."""
        ...


@dataclass(frozen=True, slots=True)
class FanOut:
    """Runs every call in order, reporting each failure as it happens, and returns nothing."""

    on_failure: OnFailure = log_failures
    """Told of each call that raised."""

    def __call__[Payload](
        self,
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], object]],
        payload: Payload,
        /,
    ) -> None:
        """Run every call with the payload, in order."""
        for receiver, call in calls.items():
            try:
                call(payload)
            except Exception as error:
                _report(self.on_failure, event, receiver, error)


@dataclass(frozen=True, slots=True)
class AsyncFanOut:
    """Awaits every call in order, reporting each failure as it happens, and returns nothing."""

    on_failure: OnFailure = log_failures
    """Told of each call that raised."""

    async def __call__[Payload](
        self,
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], Awaitable[object]]],
        payload: Payload,
        /,
    ) -> None:
        """Await every call with the payload in order, each before starting the next."""
        for receiver, call in calls.items():
            try:
                await call(payload)
            except Exception as error:
                _report(self.on_failure, event, receiver, error)


@dataclass(frozen=True, slots=True)
class Respond:
    """Runs the one call and returns its reply."""

    def __call__[Payload, Reply](
        self,
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], Reply]],
        payload: Payload,
        /,
    ) -> Reply:
        """Run the one call with the payload and return its reply."""
        return _responder(event, calls)(payload)


@dataclass(frozen=True, slots=True)
class AsyncRespond:
    """Awaits the one call and returns its reply."""

    async def __call__[Payload, Reply](
        self,
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], Awaitable[Reply]]],
        payload: Payload,
        /,
    ) -> Reply:
        """Await the one call with the payload and return its reply."""
        return await _responder(event, calls)(payload)


@dataclass(frozen=True, slots=True)
class AfterCommit:
    """Runs the dispatch after the open transaction commits, or now if none is open."""

    dispatch: Dispatcher
    """The dispatcher it runs."""

    def __call__[Payload](
        self,
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], Any]],
        payload: Payload,
        /,
    ) -> Any:
        """Run the dispatch now with no transaction open, or hold it and return `None`."""
        opened = open_transaction()
        if opened is None:
            return self.dispatch(event, calls, payload)
        opened.after_commit(partial(self.dispatch, event, calls, payload))
        return None


@dataclass(frozen=True, slots=True)
class AsyncAfterCommit:
    """Awaits the dispatch after the open async transaction commits, or now if none is open."""

    dispatch: AsyncDispatcher
    """The dispatcher it awaits."""

    async def __call__[Payload](
        self,
        event: Named,
        calls: Mapping[Callable[[Payload], object], Callable[[Payload], Awaitable[Any]]],
        payload: Payload,
        /,
    ) -> Any:
        """Await the dispatch now with no transaction open, or hold it and return `None`."""
        opened = require_async(open_transaction())
        if opened is None:
            return await self.dispatch(event, calls, payload)
        opened.async_after_commit(partial(self.dispatch, event, calls, payload))
        return None


def dispatcher_for[D](dispatchers: Mapping[type, D], event: Named, pattern: object, /) -> D:
    """Return the dispatcher for the pattern's exact type."""
    try:
        return dispatchers[type(pattern)]
    except KeyError:
        raise TypeError(_NO_DISPATCHER.format(type(pattern).__name__, event.name)) from None


def _report(
    on_failure: OnFailure, event: Named, receiver: Callable[..., object], error: Exception, /
) -> None:
    """Tell `on_failure` of the failure, logging an error it raises against it."""
    try:
        on_failure(event, receiver, error)
    except Exception:
        _logger.exception(_FAILED, on_failure, event.name)


def _responder[Receiver, Call](event: Named, calls: Mapping[Receiver, Call], /) -> Call:
    """Return the one responder, refusing none or several."""
    if len(calls) == 1:
        return next(iter(calls.values()))
    if not calls:
        raise NoResponderError(_NO_RESPONDER.format(event.name))
    raise MultipleRespondersError(_RESPONDERS.format(event.name, len(calls)))


SYNC_DISPATCHERS: Mapping[type, Dispatcher] = MappingProxyType(
    {PubSub: AfterCommit(FanOut()), Request: Respond()}
)
"""The built-in dispatchers, by pattern type."""

ASYNC_DISPATCHERS: Mapping[type, AsyncDispatcher] = MappingProxyType(
    {PubSub: AsyncAfterCommit(AsyncFanOut()), Request: AsyncRespond()}
)
"""The built-in async dispatchers, by pattern type."""

_FAILED = "%r failed handling %r"
_NO_RESPONDER = "no responder attached to request {!r}"
_RESPONDERS = "request {!r} has {} responders; exactly one is required"
_NO_DISPATCHER = "no dispatcher for {!r} events like {!r}; give one in dispatchers="
