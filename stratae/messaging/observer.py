"""
Attach functions to events, and run them when an event is emitted.

{py:class}`Events` runs its functions synchronously, in this process, while the event is
emitted. Nothing is stored and nothing is routed. `@events.handle(event)` attaches a function,
typed by the event. `events.emit(event, payload)` runs every function attached to it, as its
pattern says. Pub/sub runs each function and returns nothing. A request runs its one responder
and returns the reply.

A pub/sub function that raises never stops the rest, and its error never reaches the emitter.
Each error goes to `on_failure`, which is {py:func}`log_failures` unless another is given. A
responder's error does reach the emitter, which is waiting for its reply.

`Events` delivers immediate events only, since it runs functions at once. An event of any other
delivery mode is refused when it's handled or emitted. An `async def` function is refused when
it's attached, since `Events` can't await it.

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
from collections.abc import Callable, Iterable, Mapping
from functools import partial
from typing import Any, overload

from stratae.callables import is_async_callable
from stratae.messaging.dispatch import SYNC_DISPATCHERS, Dispatcher, dispatcher_for
from stratae.messaging.event import Event, Immediate, Named, Pattern, PubSub, Signal
from stratae.messaging.handling import Handles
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


class Events:
    """Functions attached to events, run synchronously when an event is emitted."""

    __slots__ = ("_dispatchers", "_on_failure", "_registry")

    def __init__(
        self,
        *,
        dispatchers: Mapping[type, Dispatcher] | None = None,
        on_failure: OnFailure = log_failures,
    ) -> None:
        """
        Make an empty set of attachments.

        :param dispatchers: The dispatcher for each pattern type, replacing the built-in ones
            whole. Extend them with `{**SYNC_DISPATCHERS, Gather: gather}`.
        :param on_failure: Told of each function that raised while handling a pub/sub event.
        """
        self._dispatchers = SYNC_DISPATCHERS if dispatchers is None else dispatchers
        self._on_failure = on_failure
        self._registry = Registry[Callable[..., object], Callable[..., object]]()

    def handle[E: Named](self, event: E, /) -> Handles[E]:
        """
        Return a decorator that attaches a function to the event.

        :param event: The event.
        :returns: The decorator, typed by the event.
        :raises TypeError: If the event isn't immediate, or there's no dispatcher for its
            pattern.
        """
        _dispatcher(self._dispatchers, event)
        return Handles(event, partial(self._attach, event))

    def remove(self, event: Named, fn: Callable[..., object], /) -> None:
        """
        Detach the function from the event, doing nothing if it isn't attached.

        :param event: The event.
        :param fn: The function.
        """
        self._registry.unregister(event, fn)

    def handlers(self, event: Named, /) -> tuple[Callable[..., object], ...]:
        """
        Return the functions attached to the event.

        :param event: The event.
        :returns: The functions, in the order they were attached.
        """
        return tuple(self._registry.calls(event))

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
        dispatch = _dispatcher(self._dispatchers, event)
        calls = self._registry.calls(event)
        if payload is not _NO_PAYLOAD:
            calls = {fn: partial(fn, payload) for fn in calls}
        result = dispatch(event, calls)
        if type(event.pattern) is not PubSub:
            return result
        _report_failures(self._on_failure, event, result)
        return None

    def _attach(self, event: Named, fn: Callable[..., object], /) -> None:
        """Attach the function, refusing an async one."""
        if is_async_callable(fn):
            raise TypeError(_ASYNC.format(fn))
        self._registry.register(event, fn, fn)


def _dispatcher[D](dispatchers: Mapping[type, D], event: Named, /) -> D:
    """Return the event's dispatcher, refusing an event that isn't immediate."""
    mode = event.pattern.mode
    if type(mode) is not Immediate:
        raise TypeError(_NOT_IMMEDIATE.format(event.name, mode.label))
    return dispatcher_for(dispatchers, event, event.pattern)


def _report_failures(
    on_failure: OnFailure,
    event: Named,
    failures: Iterable[tuple[Callable[..., object], Exception]],
    /,
) -> None:
    """Tell `on_failure` of each failure, logging an error it raises in turn."""
    for fn, error in failures:
        try:
            on_failure(event, fn, error)
        except Exception as failed:
            log_failures(event, on_failure, failed)


_NOT_IMMEDIATE = "Events and AsyncEvents deliver immediate events only, and {!r} is {}"
_ASYNC = "Events runs functions synchronously and can't await {!r}; use AsyncEvents"
