"""
Observe an event being published or handled, with hooks passed where it meets a bus.

{py:class}`Hooks` holds four tuples of hooks, run around one call: `before` it, then
`success` or `failure`, then `complete`. Pass them to a bus's `emit` or `bind` as `hooks=`,
around each emit, or to its `handle`, around that handler. Both run inside the emission's
envelope. Every hook takes the event first, so one hook can serve many events. Hooks are
typed by the event they're passed with: its payload, and the result they see.

- `before(event, payload)` runs first, and may stop the call: if one raises, nothing is
  dispatched and the error propagates.
- `success(event, payload, reply)` runs if the call returned.
- `failure(event, payload, error)` runs if the call raised an `Exception`, not on
  cancellation.
- `complete(event, payload, error)` runs last, with the call's error, or `None`.

`success`, `failure` and `complete` only observe. Every one of them runs, and one that
raises is logged rather than changing the call's outcome: its reply, or its error, stands.
Use `before`, or bus middleware, for anything that should be able to fail the call.

A hook returns `None`, or on an async bus an awaitable resolving to `None`. Nothing reads what
a hook returns, so any other result is a mistake, and is refused with `TypeError`: a `before`
hook's refusal stops the call, and an observing hook's is logged.

On an async bus, the observing hooks in a slot run concurrently, so a slow one doesn't hold
up the others; `complete` still runs after `success` or `failure`. `before` hooks, and every
hook on a sync bus, run one after another, in order.

Stratae's adapters run hooks inside their middleware, so both apply wherever hooks are passed.
{py:func}`run_hooks` and {py:func}`run_hooks_async` run hooks alone, around any call.

````{example} Auditing requests as they're published and handled
```{code-block} python
from stratae.events import DirectBus, Hooks, Request

class PlaceOrder:
    def __init__(self, item: str) -> None:
        self.item = item

class Order:
    def __init__(self, item: str) -> None:
        self.item = item

def audit_success(event, payload, reply) -> None:
    print(f"{event.name}: {payload.item} -> {type(reply).__name__}")

def audit_failure(event, payload, error) -> None:
    print(f"{event.name}: {payload.item} failed: {error}")

def check_stock(event, payload) -> None:
    print(f"checking stock for {payload.item}")

place_order_event = Request(PlaceOrder, reply=Order)
audit = Hooks(success=(audit_success,), failure=(audit_failure,))

bus = DirectBus()
place_order = bus.bind(place_order_event, factory=PlaceOrder, hooks=audit)

@bus.handle(place_order_event, hooks=Hooks(before=(check_stock,)))
def handle_place_order(command: PlaceOrder) -> Order:
    if command.item == "unicorn":
        raise LookupError("out of stock")
    return Order(command.item)

place_order(item="lamp")
try:
    place_order(item="unicorn")
except LookupError:
    pass
```
```{output}
checking stock for lamp
PlaceOrder: lamp -> Order
checking stock for unicorn
PlaceOrder: unicorn failed: out of stock
```
````
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from inspect import isawaitable
from types import CoroutineType
from typing import TYPE_CHECKING, NoReturn

from stratae._checked import checked_callables
from stratae.callables import is_async_callable

if TYPE_CHECKING:
    from stratae.events.protocols import AnyEvent

_log = logging.getLogger(__name__)

_SLOTS = ("before", "success", "failure", "complete")

_ASYNC_HOOK_ON_SYNC_PATH = (
    "hook {!r} returned an awaitable, but these hooks run synchronously; use an async bus"
)

_RETURNED_VALUE = "hook {!r} returned {!r}, but a hook returns None"

type _Returns = Awaitable[None] | None
"""What a hook returns: `None`, or on an async bus an awaitable resolving to it."""


@dataclass(frozen=True, slots=True, init=False)
class Hooks[Payload, Result]:
    """
    Hooks run around publishing or handling an event, sync or async.

    Typed by the event's payload and the result the hooks see: what emitting returns for publish
    hooks, and what the handler returns for handle hooks. Hooks taking a wider payload or result
    serve a narrower one, so `Hooks[object, object]` can be passed with any event.
    """

    before: tuple[Callable[["AnyEvent", Payload], _Returns], ...]
    """Run before the call; one raising stops it."""
    success: tuple[Callable[["AnyEvent", Payload, Result], _Returns], ...]
    """Run with the reply after the call returns; errors are logged."""
    failure: tuple[Callable[["AnyEvent", Payload, Exception], _Returns], ...]
    """Run with the error after the call raises an `Exception`; errors are logged."""
    complete: tuple[Callable[["AnyEvent", Payload, BaseException | None], _Returns], ...]
    """Run last, always, with the call's error or `None`; errors are logged."""
    has_async: bool = field(init=False, repr=False, compare=False)
    """Whether any hook is async, so a sync bus can refuse them."""

    def __init__(
        self,
        before: tuple[Callable[["AnyEvent", Payload], _Returns], ...] = (),
        success: tuple[Callable[["AnyEvent", Payload, Result], _Returns], ...] = (),
        failure: tuple[Callable[["AnyEvent", Payload, Exception], _Returns], ...] = (),
        complete: tuple[Callable[["AnyEvent", Payload, BaseException | None], _Returns], ...] = (),
    ) -> None:
        """
        Freeze each slot as a tuple, refusing a lone hook, and note whether any is async.

        :param before: Run before the call; one raising stops it.
        :param success: Run with the reply after the call returns.
        :param failure: Run with the error after the call raises an `Exception`.
        :param complete: Run last, always, with the call's error or `None`.
        :raises TypeError: If a slot is a single callable or a string, or holds something that
            isn't callable.
        """
        slots = (before, success, failure, complete)
        for slot, hooks in zip(_SLOTS, slots, strict=True):
            object.__setattr__(self, slot, checked_callables(hooks, f"Hooks {slot}="))
        is_async = any(is_async_callable(hook) for slot in _SLOTS for hook in getattr(self, slot))
        object.__setattr__(self, "has_async", is_async)


def _refuse(result: object, hook: object) -> NoReturn:
    """
    Raise TypeError for a sync path's hook result that isn't `None`.

    An awaitable is closed first, if it can be, so it isn't left unawaited. Callers test for
    `None` themselves, since nearly every hook returns it and a call costs more than the test.
    """
    if isawaitable(result):
        close = getattr(result, "close", None)
        if close is not None:
            close()
        raise TypeError(_ASYNC_HOOK_ON_SYNC_PATH.format(hook))
    _refuse_value(result, hook)


def _refuse_value(result: object, hook: object) -> NoReturn:
    """Raise TypeError for a hook that returned, or resolved to, a value instead of `None`."""
    raise TypeError(_RETURNED_VALUE.format(hook, result))


def _observe[*Args](
    hooks: tuple[Callable[["AnyEvent", *Args], _Returns], ...], event: "AnyEvent", *args: *Args
) -> None:
    """Run every observing hook, logging any that raises instead of propagating it."""
    for hook in hooks:
        try:
            if (result := hook(event, *args)) is not None:
                _refuse(result, hook)
        except Exception:
            _log.exception("hook %r for event '%s' failed", hook, event.name)


def run_hooks[**P, Payload, Result](
    hooks: Hooks[Payload, Result],
    event: "AnyEvent",
    payload: Payload,
    call: Callable[P, Result],
    *args: P.args,
    **kwargs: P.kwargs,
) -> Result:
    """
    Run `call(*args, **kwargs)` inside sync hooks, returning or raising what it does.

    :param hooks: The hooks to run. Must all be sync.
    :param event: The event, passed to every hook.
    :param payload: The payload, passed to every hook.
    :param call: The publish or handler call the hooks observe.
    :returns: What `call` returns.
    :raises TypeError: If a before hook returns anything but `None`.
    """
    for hook in hooks.before:
        if (result := hook(event, payload)) is not None:
            _refuse(result, hook)
    try:
        reply = call(*args, **kwargs)
    except Exception as exc:
        _observe(hooks.failure, event, payload, exc)
        _observe(hooks.complete, event, payload, exc)
        raise
    except BaseException as exc:
        _observe(hooks.complete, event, payload, exc)
        raise
    _observe(hooks.success, event, payload, reply)
    _observe(hooks.complete, event, payload, None)
    return reply


async def _observe_one[*Args](
    hook: Callable[["AnyEvent", *Args], _Returns], event: "AnyEvent", *args: *Args
) -> None:
    """Run one observing hook, sync or async, logging it if it raises."""
    try:
        result: object = hook(event, *args)
        # None and coroutines skip isawaitable, which costs several times either test.
        if result is not None and (isinstance(result, CoroutineType) or isawaitable(result)):
            result = await result
        if result is not None:
            _refuse_value(result, hook)
    except Exception:
        _log.exception("hook %r for event '%s' failed", hook, event.name)


async def _observe_async[*Args](
    hooks: tuple[Callable[["AnyEvent", *Args], _Returns], ...], event: "AnyEvent", *args: *Args
) -> None:
    """Run every observing hook concurrently, so a slow one doesn't hold up the rest."""
    if len(hooks) == 1:
        await _observe_one(hooks[0], event, *args)
    elif hooks:
        await asyncio.gather(*(_observe_one(hook, event, *args) for hook in hooks))


async def run_hooks_async[**P, Payload, Result](
    hooks: Hooks[Payload, Result],
    event: "AnyEvent",
    payload: Payload,
    call: Callable[P, Awaitable[Result]],
    *args: P.args,
    **kwargs: P.kwargs,
) -> Result:
    """
    Await `call(*args, **kwargs)` inside hooks, sync or async, returning or raising its result.

    :param hooks: The hooks to run.
    :param event: The event, passed to every hook.
    :param payload: The payload, passed to every hook.
    :param call: The publish or handler call the hooks observe.
    :returns: What `call` resolves to.
    :raises TypeError: If a before hook returns, or resolves to, anything but `None`.
    """
    for hook in hooks.before:
        result: object = hook(event, payload)
        # None and coroutines skip isawaitable, which costs several times either test.
        if result is not None and (isinstance(result, CoroutineType) or isawaitable(result)):
            result = await result
        if result is not None:
            _refuse_value(result, hook)
    try:
        reply = await call(*args, **kwargs)
    except Exception as exc:
        await _observe_async(hooks.failure, event, payload, exc)
        await _observe_async(hooks.complete, event, payload, exc)
        raise
    except BaseException as exc:
        await _observe_async(hooks.complete, event, payload, exc)
        raise
    await _observe_async(hooks.success, event, payload, reply)
    await _observe_async(hooks.complete, event, payload, None)
    return reply
