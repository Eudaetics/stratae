"""
Run an event's calls and combine their results.

A dispatcher takes an event and its calls, which take no arguments, each keyed by the function
it runs. It returns what the emit returns. {py:func}`dispatcher_for` finds one by the exact type
of the event's pattern, so a subclass doesn't inherit its parent's.

{py:class}`FanOut` runs every call of a pub/sub event in order, and returns nothing. A call
that raises an {py:exc}`Exception` doesn't stop the rest. Its error goes to the fan-out's
`on_failure` as it happens, which is {py:func}`log_failures` unless another is given. An error
`on_failure` raises is logged too. Any other {py:exc}`BaseException` propagates.
{py:func}`respond` runs a request's one responder and returns its reply. It refuses none or
several before running anything. {py:class}`AsyncFanOut` and {py:func}`respond_async` await
their calls.

{py:data}`SYNC_DISPATCHERS` and {py:data}`ASYNC_DISPATCHERS` hold the built-in dispatchers. To
dispatch a pattern of your own, or send failures elsewhere, extend one.

````{example} A fan-out reporting a failure
```{code-block} python
from stratae.messaging.dispatch import FanOut
from stratae.messaging.event import pubsub

saved = pubsub(name="saved")

def report(event, fn, error):
    print(f"{fn.__name__} failed handling {event.name}: {error}")

def audit() -> None:
    raise RuntimeError("the audit store is down")

def log() -> None:
    print("logged")

FanOut(report)(saved, {audit: audit, log: log})
```
```{output}
audit failed handling saved: the audit store is down
logged
```
````

````{example} A request with no responder
```{code-block} python
from stratae.messaging.dispatch import respond
from stratae.messaging.errors import NoResponderError
from stratae.messaging.event import request

price = request(name="price", reply=int)

def lookup() -> int:
    return 42

print(respond(price, {lookup: lookup}))

try:
    respond(price, {})
except NoResponderError as error:
    print(error)
```
```{output}
42
no responder attached to request 'price'
```
````

````{example} A pattern of a user's own
```{code-block} python
from dataclasses import dataclass

from stratae.messaging.dispatch import SYNC_DISPATCHERS, dispatcher_for
from stratae.messaging.event import Immediate, Signal

@dataclass(frozen=True, slots=True)
class Gather:
    @property
    def emits(self) -> type[list[int]]:
        return list

    @property
    def answers(self) -> bool:
        return False

    @property
    def local_only(self) -> bool:
        return True

    @property
    def mode(self) -> Immediate:
        return Immediate()

    def returned(self, result: int, /) -> None:
        pass

def gather(event, calls, /):
    return [call() for call in calls.values()]

def style() -> int:
    return 1

def types() -> int:
    return 2

lint = Signal("lint", Gather())
dispatchers = {**SYNC_DISPATCHERS, Gather: gather}
dispatch = dispatcher_for(dispatchers, lint, lint.pattern)
print(dispatch(lint, {style: style, types: types}))

try:
    dispatcher_for(SYNC_DISPATCHERS, lint, lint.pattern)
except TypeError as error:
    print(error)
```
```{output}
[1, 2]
no dispatcher for 'Gather' events like 'lint'; give one in dispatchers=
```
````
"""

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
    """
    Log a function's failure at `ERROR`, with its traceback.

    :param event: The event it was handling.
    :param fn: The function that raised.
    :param error: What it raised.
    """
    _logger.error("%r failed handling %r", fn, event.name, exc_info=error)


class Dispatcher(Protocol):
    """Runs an event's calls and returns what the emit returns."""

    def __call__(
        self, event: Named, calls: Mapping[Callable[..., object], Callable[[], Any]], /
    ) -> Any:
        """
        Run the calls.

        :param event: The event being emitted.
        :param calls: The calls, by the function each runs.
        :returns: What the emit returns.
        """
        ...


class AsyncDispatcher(Protocol):
    """Awaits an event's calls and returns what the emit returns."""

    def __call__(
        self, event: Named, calls: Mapping[Callable[..., object], Callable[[], Awaitable[Any]]], /
    ) -> Awaitable[Any]:
        """
        Await the calls.

        :param event: The event being emitted.
        :param calls: The calls, by the function each runs.
        :returns: What the emit returns.
        """
        ...


@dataclass(frozen=True, slots=True)
class FanOut:
    """Runs every call in order, reporting each failure as it happens, and returns nothing."""

    on_failure: OnFailure = log_failures
    """Told of each call that raised."""

    def __call__(
        self, event: Named, calls: Mapping[Callable[..., object], Callable[[], object]], /
    ) -> None:
        """
        Run every call in order.

        :param event: The event being emitted.
        :param calls: The calls, by the function each runs.
        """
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
        """
        Await every call in order, each before starting the next.

        :param event: The event being emitted.
        :param calls: The calls, by the function each runs.
        """
        for fn, call in calls.items():
            try:
                await call()
            except Exception as error:
                _report(self.on_failure, event, fn, error)


def respond[R](event: Named, calls: Mapping[Callable[..., object], Callable[[], R]], /) -> R:
    """
    Run the one call and return its reply.

    :param event: The request being emitted.
    :param calls: The calls, by the function each runs.
    :returns: The reply.
    :raises NoResponderError: If there are no calls.
    :raises MultipleRespondersError: If there are several.
    """
    return _responder(event, calls)()


async def respond_async[R](
    event: Named, calls: Mapping[Callable[..., object], Callable[[], Awaitable[R]]], /
) -> R:
    """
    Await the one call and return its reply.

    :param event: The request being emitted.
    :param calls: The calls, by the function each runs.
    :returns: The reply.
    :raises NoResponderError: If there are no calls.
    :raises MultipleRespondersError: If there are several.
    """
    return await _responder(event, calls)()


def dispatcher_for[D](dispatchers: Mapping[type, D], event: Named, pattern: object, /) -> D:
    """
    Return the dispatcher for the pattern's exact type.

    :param dispatchers: The dispatchers, by pattern type.
    :param event: The event, for the error.
    :param pattern: The event's pattern.
    :raises TypeError: If there's no dispatcher for its type.
    """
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
