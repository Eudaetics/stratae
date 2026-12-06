"""
Run an event's calls and combine their results.

A dispatcher takes an event and its calls, which take no arguments. It returns what the emit
returns. {py:func}`dispatcher_for` finds one by the exact type of the event's pattern, so a
subclass doesn't inherit its parent's.

{py:func}`fan_out` runs every call of a pub/sub event in order. A call that raises an
{py:exc}`Exception` doesn't stop the rest, and its error is returned with its key. Any other
{py:exc}`BaseException` propagates. {py:func}`respond` runs a request's one responder and
returns its reply. It refuses none or several before running anything. {py:func}`fan_out_async`
and {py:func}`respond_async` await their calls.

{py:data}`SYNC_DISPATCHERS` and {py:data}`ASYNC_DISPATCHERS` hold the built-in dispatchers. To
dispatch a pattern of your own, extend one.

````{example} A fan-out returning a failure
```{code-block} python
from stratae.messaging.dispatch import fan_out
from stratae.messaging.event import pubsub

saved = pubsub(name="saved")

def log() -> None:
    print("logged")

def audit() -> None:
    raise RuntimeError("the audit store is down")

for key, error in fan_out(saved, {"audit": audit, "log": log}):
    print(key, error)
```
```{output}
logged
audit the audit store is down
```
````

````{example} A request with no responder
```{code-block} python
from stratae.messaging.dispatch import respond
from stratae.messaging.errors import NoResponderError
from stratae.messaging.event import request

price = request(name="price", reply=int)
print(respond(price, {"lookup": lambda: 42}))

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

lint = Signal("lint", Gather())
dispatchers = {**SYNC_DISPATCHERS, Gather: gather}
dispatch = dispatcher_for("Events", dispatchers, lint, lint.pattern)
print(dispatch(lint, {"style": lambda: 1, "types": lambda: 2}))

try:
    dispatcher_for("Events", SYNC_DISPATCHERS, lint, lint.pattern)
except TypeError as error:
    print(error)
```
```{output}
[1, 2]
Events has no dispatcher for 'Gather' events like 'lint'; give it one
```
````
"""

from collections.abc import Awaitable, Callable, Mapping
from types import MappingProxyType
from typing import Any, Protocol

from stratae.messaging.errors import MultipleRespondersError, NoResponderError
from stratae.messaging.event import Named, PubSub, Request


class Dispatcher(Protocol):
    """Runs an event's calls and returns what the emit returns."""

    def __call__[K](self, event: Named, calls: Mapping[K, Callable[[], Any]], /) -> Any:
        """
        Run the calls.

        :param event: The event being emitted.
        :param calls: The calls, by key.
        :returns: What the emit returns.
        """
        ...


class AsyncDispatcher(Protocol):
    """Awaits an event's calls and returns what the emit returns."""

    def __call__[K](
        self, event: Named, calls: Mapping[K, Callable[[], Awaitable[Any]]], /
    ) -> Awaitable[Any]:
        """
        Await the calls.

        :param event: The event being emitted.
        :param calls: The calls, by key.
        :returns: What the emit returns.
        """
        ...


def fan_out[K](
    _event: Named, calls: Mapping[K, Callable[[], object]], /
) -> list[tuple[K, Exception]]:
    """
    Run every call in order.

    :param _event: Unused.
    :param calls: The calls, by key.
    :returns: The key and error of each call that raised.
    """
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
    """
    Await every call in order.

    :param _event: Unused.
    :param calls: The calls, by key.
    :returns: The key and error of each call that raised.
    """
    failures: list[tuple[K, Exception]] = []
    for key, call in calls.items():
        try:
            await call()
        except Exception as error:
            failures.append((key, error))
    return failures


def respond[K, R](event: Named, calls: Mapping[K, Callable[[], R]], /) -> R:
    """
    Run the one call and return its reply.

    :param event: The request being emitted.
    :param calls: The calls, by key.
    :returns: The reply.
    :raises NoResponderError: If there are no calls.
    :raises MultipleRespondersError: If there are several.
    """
    return _responder(event, calls)()


async def respond_async[K, R](event: Named, calls: Mapping[K, Callable[[], Awaitable[R]]], /) -> R:
    """
    Await the one call and return its reply.

    :param event: The request being emitted.
    :param calls: The calls, by key.
    :returns: The reply.
    :raises NoResponderError: If there are no calls.
    :raises MultipleRespondersError: If there are several.
    """
    return await _responder(event, calls)()


def dispatcher_for[D](
    owner: str, dispatchers: Mapping[type, D], event: Named, pattern: object, /
) -> D:
    """
    Return the dispatcher for the pattern's exact type.

    :param owner: The owner's class name, for the error.
    :param dispatchers: The dispatchers, by pattern type.
    :param event: The event, for the error.
    :param pattern: The event's pattern.
    :raises TypeError: If there's no dispatcher for its type.
    """
    try:
        return dispatchers[type(pattern)]
    except KeyError:
        raise TypeError(_NO_DISPATCHER.format(owner, type(pattern).__name__, event.name)) from None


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
_NO_DISPATCHER = "{} has no dispatcher for {!r} events like {!r}; give it one"
