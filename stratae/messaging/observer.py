"""
Attach functions to events, and run them when an event is emitted.

{py:class}`Events` runs its functions synchronously, in this process, while the event is
emitted. {py:class}`AsyncEvents` is the same for async code: its `emit` is awaited, and it awaits
sync and async functions alike, one at a time in the order they were attached.

Nothing is stored and nothing is routed. `@events.handle(event)` attaches a function, typed by
the event. `events.emit(event, payload)` runs every function attached to it, as its
pattern says. Pub/sub runs each function and returns nothing. A request runs its one responder
and returns the reply.

A pub/sub function that raises never stops the rest, and its error never reaches the emitter.
Each error goes to `on_failure`, which is {py:func}`log_failures` unless another is given. A
responder's error does reach the emitter, which is waiting for its reply.

Both deliver immediate events only, since they run functions at once. An event of any other
delivery mode is refused when it's handled or emitted. An `async def` function is refused by
`Events` when it's attached, since `Events` can't await it.

````{example} Attaching and emitting
```{code-block} python
from stratae.messaging import Events, pubsub, request

class OrderPlaced:
    pass

placed = pubsub(OrderPlaced)
price = request(name="price", reply=int)
events = Events()

@events.handle(placed)
def notify(order: OrderPlaced) -> None:
    print("notified")

@events.handle(price)
def lookup() -> int:
    return 42

events.emit(placed, OrderPlaced())
print(events.emit(price))
```
```{output}
notified
42
```
````

````{example} Awaiting sync and async functions
```{code-block} python
import asyncio

from stratae.messaging import AsyncEvents, pubsub

saved = pubsub(name="saved")
events = AsyncEvents()

@events.handle(saved)
def audit() -> None:
    print("audited")

@events.handle(saved)
async def notify() -> None:
    await asyncio.sleep(0)
    print("notified")

asyncio.run(events.emit(saved))
```
```{output}
audited
notified
```
````

````{example} A failure reaching on_failure
```{code-block} python
from stratae.messaging import Events, pubsub

saved = pubsub(name="saved")

def report(event, fn, error):
    print(f"{fn.__name__} failed handling {event.name}: {error}")

events = Events(on_failure=report)

@events.handle(saved)
def audit() -> None:
    raise RuntimeError("the audit store is down")

@events.handle(saved)
def log() -> None:
    print("logged")

events.emit(saved)
```
```{output}
audit failed handling saved: the audit store is down
logged
```
````
"""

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
    """
    Log a function's failure at `ERROR`, with its traceback.

    :param event: The event it was handling.
    :param fn: The function that raised.
    :param error: What it raised.
    """
    _logger.error("%r failed handling %r", fn, event.name, exc_info=error)


class BaseEvents[Result, D]:
    """
    What {py:class}`Events` and {py:class}`AsyncEvents` share.

    It's typed by what each attached call returns, and by the kind of dispatcher.
    """

    __slots__ = ("_dispatchers", "_on_failure", "_registry")

    _default_dispatchers: Mapping[type, D]

    def __init__(
        self,
        *,
        dispatchers: Mapping[type, D] | None = None,
        on_failure: OnFailure = log_failures,
    ) -> None:
        """
        Make an empty set of attachments.

        :param dispatchers: The dispatcher for each pattern type, replacing the built-in ones
            whole. Extend them with `{**SYNC_DISPATCHERS, Gather: gather}`, or
            `ASYNC_DISPATCHERS` on {py:class}`AsyncEvents`.
        :param on_failure: Told of each function that raised while handling a pub/sub event.
        """
        self._dispatchers = self._default_dispatchers if dispatchers is None else dispatchers
        self._on_failure = on_failure
        self._registry = Registry[Callable[..., object], Callable[..., Result]]()

    def remove(self, event: Named, fn: Callable[..., object], /) -> None:
        """
        Detach the function from the event, doing nothing if it isn't attached.

        :param event: The event.
        :param fn: The function, as it was attached.
        """
        self._registry.unregister(event, fn)

    def handlers(self, event: Named, /) -> tuple[Callable[..., object], ...]:
        """
        Return the functions attached to the event.

        :param event: The event.
        :returns: The functions as they were attached, in that order.
        """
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
        """
        Return what the emit returns: the dispatcher's result, or nothing for pub/sub.

        Pub/sub's result is its failures. Each goes to `on_failure`, and an error `on_failure`
        raises is logged.
        """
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
        """
        Return a decorator that attaches a function to the event.

        :param event: The event.
        :returns: The decorator, typed by the event.
        :raises TypeError: If the event isn't immediate, or there's no dispatcher for its
            pattern.
        """
        self._dispatcher(event)
        return Handles(event, partial(self._attach, event))

    @overload
    def emit[Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], payload: Payload, /
    ) -> Result: ...
    @overload
    def emit[Result](self, event: Signal[Pattern[Result, Any]], /) -> Result: ...
    def emit(self, event: Named, payload: object = _NO_PAYLOAD, /) -> object:
        """
        Run every function attached to the event, as its pattern says.

        :param event: The event.
        :param payload: Its payload. A signal takes none.
        :returns: What the pattern says emitting returns: nothing for pub/sub, the reply for a
            request.
        :raises TypeError: If the event isn't immediate, or there's no dispatcher for its
            pattern.
        """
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
        """
        Return a decorator that attaches a sync or async function to the event.

        :param event: The event.
        :returns: The decorator, typed by the event.
        :raises TypeError: If the event isn't immediate, or there's no dispatcher for its
            pattern.
        """
        self._dispatcher(event)
        return AsyncHandles(event, partial(self._attach, event))

    @overload
    async def emit[Payload, Result](
        self, event: Event[Payload, Pattern[Result, Any]], payload: Payload, /
    ) -> Result: ...
    @overload
    async def emit[Result](self, event: Signal[Pattern[Result, Any]], /) -> Result: ...
    async def emit(self, event: Named, payload: object = _NO_PAYLOAD, /) -> object:
        """
        Await every function attached to the event, as its pattern says.

        :param event: The event.
        :param payload: Its payload. A signal takes none.
        :returns: What the pattern says emitting returns: nothing for pub/sub, the reply for a
            request.
        :raises TypeError: If the event isn't immediate, or there's no dispatcher for its
            pattern.
        """
        dispatch = self._dispatcher(event)
        return self._settled(event, await dispatch(event, self._calls(event, payload)))

    def _attach(self, event: Named, fn: Callable[..., object], /) -> None:
        """Attach the function, as an awaitable call if it's sync."""
        self._registry.register(event, fn, awaitable(fn))


_NOT_IMMEDIATE = "Events and AsyncEvents deliver immediate events only, and {!r} is {}"
_ASYNC = "Events runs functions synchronously and can't await {!r}; use AsyncEvents"
