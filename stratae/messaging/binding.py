"""Bind an event to what emits it, as a plain function."""

from collections.abc import Awaitable, Callable, Coroutine
from functools import partial, update_wrapper
from inspect import Parameter, Signature, signature
from types import NoneType
from typing import Any, overload

from stratae.callables import AsyncFn, SyncFn, is_async_callable
from stratae.messaging.event import Event, Pattern

type _Emit[Payload, Result, Returns] = Callable[
    [Event[Payload, Pattern[Result, Any]], Payload], Returns
]
type _AnyEmit[Payload] = (
    SyncFn[[Event[Payload, Pattern[Any, Any]], Payload], object]
    | AsyncFn[[Event[Payload, Pattern[Any, Any]], Payload], object]
)
type _Factory[**Args, Payload] = SyncFn[Args, Payload] | AsyncFn[Args, Payload]


@overload
def bind[Payload, Result, Returns](
    event: Event[Payload, Pattern[Result, Any]],
    emit: _Emit[Payload, Result, Returns],
    /,
) -> Callable[[Payload], Returns]: ...
@overload
def bind[**Args, Payload, Result](
    event: Event[Payload, Pattern[Result, Any]],
    emit: _Emit[Payload, Result, Coroutine[Any, Any, Result]],
    /,
    *,
    factory: Callable[Args, Awaitable[Payload]],
) -> Callable[Args, Coroutine[Any, Any, Result]]: ...
@overload
def bind[**Args, Payload, Result, Returns](
    event: Event[Payload, Pattern[Result, Any]],
    emit: _Emit[Payload, Result, Returns],
    /,
    *,
    factory: Callable[Args, Payload],
) -> Callable[Args, Returns]: ...
def bind[**Args, Payload](
    event: Event[Payload, Pattern[Any, Any]],
    emit: _AnyEmit[Payload],
    /,
    *,
    factory: _Factory[Args, Payload] | None = None,
) -> Callable[..., object]:
    """Return a function that emits the event through `emit`, with its payload from `factory`."""
    reply = event.pattern.emits
    returns = None if reply is NoneType else reply
    if factory is None:
        bound = partial(emit, event)
        payload = Parameter("payload", Parameter.POSITIONAL_ONLY, annotation=event.payload)
        vars(bound).update(
            __name__=event.name,
            __doc__=None,
            __signature__=Signature([payload], return_annotation=returns),
        )
        return bound
    built = update_wrapper(_built(event, emit, factory), factory)
    vars(built)["__signature__"] = signature(factory).replace(return_annotation=returns)
    return built


def _built[**Args, Payload](
    event: Event[Payload, Pattern[Any, Any]],
    emit: _AnyEmit[Payload],
    factory: _Factory[Args, Payload],
    /,
) -> Callable[Args, object]:
    """Return a function that builds the payload with `factory`, then emits it."""
    if not is_async_callable(emit):
        if is_async_callable(factory):
            raise TypeError(_SYNC_FACTORY.format(factory))
        return lambda *args, **kwargs: emit(event, factory(*args, **kwargs))
    if is_async_callable(factory):

        async def awaited(*args: Args.args, **kwargs: Args.kwargs) -> object:
            return await emit(event, await factory(*args, **kwargs))

        return awaited

    async def emitted(*args: Args.args, **kwargs: Args.kwargs) -> object:
        return await emit(event, factory(*args, **kwargs))

    return emitted


_SYNC_FACTORY = "a sync emitter needs a sync factory; bind an async emitter to use {!r}"
