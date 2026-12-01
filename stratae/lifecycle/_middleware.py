"""
A scope's middleware, entered as the first resources of each activation.

A scope's middleware is a generator function, given the scope. Its generator is entered and
exited as a resource's is, by {py:mod}`stratae.lifecycle._stack`, so it must yield exactly once
and raises the same errors when it doesn't. Only its exit differs: it can't swallow the
activation's error. Each middleware's exit is built once, with the scope.

A plain function whose decorator hides a generator function is taken as middleware too. Its
decorator may return the generator. What it returns is only known once it's called. So each
activation checks it and refuses anything else, such as a `@contextmanager` function's context
manager. A generator function is entered as it is, with no check.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable, Generator
from typing import Literal, NoReturn, Protocol, TypeIs

from stratae.callables import Gives, call_result
from stratae.kind import ASYNC, SYNC, Kind
from stratae.lifecycle._stack import (
    AsyncExit,
    SyncExit,
    exit_async_generator,
    exit_generator,
)
from stratae.lifecycle.exceptions import MiddlewareError
from stratae.middleware import MiddlewareKindError


class GeneratorFn[Scope](Protocol):
    """A generator function given the scope: a sync middleware."""

    def __call__(self, scope: Scope, /) -> Generator[object]:
        """Return the generator, to be entered around an activation."""
        ...


class AsyncGeneratorFn[Scope](Protocol):
    """An async generator function given the scope: an async middleware."""

    def __call__(self, scope: Scope, /) -> AsyncGenerator[object]:
        """Return the async generator, to be entered around an activation."""
        ...


type SyncLayer[Scope] = tuple[GeneratorFn[Scope], Literal[False], SyncExit]
"""A generator function middleware, flagged as sync, and its exit."""

type AsyncLayer[Scope] = tuple[AsyncGeneratorFn[Scope], Literal[True], AsyncExit]
"""An async generator function middleware, flagged as async, and its exit."""


def _gives_generator[Scope](
    item: GeneratorFn[Scope] | AsyncGeneratorFn[Scope],
) -> TypeIs[GeneratorFn[Scope]]:
    """
    Whether calling `item` gives a generator, as its code says.

    False for a callable that only returns one, such as a lambda: a scope refuses it.
    """
    return call_result(item).gives is Gives.GENERATOR


def _gives_async_generator[Scope](
    item: GeneratorFn[Scope] | AsyncGeneratorFn[Scope],
) -> TypeIs[AsyncGeneratorFn[Scope]]:
    """
    Whether calling `item` gives an async generator, as its code says.

    False for a callable that only returns one, such as a lambda: a scope refuses it.
    """
    return call_result(item).gives is Gives.ASYNC_GENERATOR


def _returning[Scope, Gen](
    item: Callable[[Scope], Gen], kind: type, owner: str, wanted: str
) -> Callable[[Scope], Gen]:
    """
    Return `item` checked on each call: what it returns must be a `kind`.

    :raises MiddlewareKindError: When called, if `item` returns anything else.
    """

    def checked(scope: Scope) -> Gen:
        gen = item(scope)
        if not isinstance(gen, kind):
            raise MiddlewareKindError(owner, item, wanted)
        return gen

    return checked


def _as_generator_fn[Scope](item: GeneratorFn[Scope], owner: str) -> GeneratorFn[Scope]:
    """Return a generator function middleware as it is, or a decorated one checked per call."""
    if call_result(item).hidden:
        return _returning(item, Generator, owner, _RETURNS_GENERATOR)
    return item


def _as_async_generator_fn[Scope](
    item: AsyncGeneratorFn[Scope], owner: str
) -> AsyncGeneratorFn[Scope]:
    """Return an async generator function middleware as it is, or a decorated one checked."""
    if call_result(item).hidden:
        return _returning(item, AsyncGenerator, owner, _RETURNS_ASYNC_GENERATOR)
    return item


_RETURNS_GENERATOR = "a generator function, or a decorator returning its generator"
_RETURNS_ASYNC_GENERATOR = (
    "an async generator function, or a decorator returning its async generator"
)


def sync_layers[Scope](
    middleware: tuple[GeneratorFn[Scope], ...], owner: str
) -> tuple[SyncLayer[Scope], ...]:
    """
    Return each of a sync scope's middleware with its exit.

    :raises MiddlewareKindError: If a middleware isn't a generator function.
    """
    found: list[SyncLayer[Scope]] = []
    for item in middleware:
        if not _gives_generator(item):
            raise MiddlewareKindError(owner, item, "a generator function")
        found.append((_as_generator_fn(item, owner), False, _leaving(item, SYNC)))
    return tuple(found)


def async_layers[Scope](
    middleware: tuple[GeneratorFn[Scope] | AsyncGeneratorFn[Scope], ...],
    owner: str,
) -> tuple[SyncLayer[Scope] | AsyncLayer[Scope], ...]:
    """
    Return each of an async scope's middleware with its kind and exit.

    :raises MiddlewareKindError: If a middleware isn't a generator function, sync or async.
    """
    found: list[SyncLayer[Scope] | AsyncLayer[Scope]] = []
    for item in middleware:
        if _gives_async_generator(item):
            found.append((_as_async_generator_fn(item, owner), True, _leaving_async(item)))
        elif _gives_generator(item):
            found.append((_as_generator_fn(item, owner), False, _leaving(item, ASYNC)))
        else:
            raise MiddlewareKindError(owner, item, "a generator function or an async one")
    return tuple(found)


def _refuse_swallow(error: BaseException, middleware: object, cancelling: bool) -> NoReturn:
    """
    Raise in place of a middleware that swallowed `error`.

    An ordinary error becomes MiddlewareError from it, so the activation still fails. Anything
    else, such as `KeyboardInterrupt`, is raised again as it is, so it still stops what it was
    meant to stop. A cancellation is raised again only while the task is still being cancelled.
    One the middleware made itself, timing the activation out, has been uncancelled by the time
    it swallows the timeout, and re-raising it would look like the task being cancelled.

    :param cancelling: Whether the task is still being cancelled. A sync scope passes `True`: it
        has no task to cancel, so any cancellation is raised again.
    """
    if isinstance(error, Exception) or (
        isinstance(error, asyncio.CancelledError) and not cancelling
    ):
        raise MiddlewareError(middleware, error) from error
    raise error


def _cancelling() -> bool:
    """Return whether the current task is being cancelled, as a swallowed cancellation shows."""
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


def _leaving(middleware: object, kind: Kind) -> SyncExit:
    """
    Return the exit for a middleware's generator, which refuses a swallowed error.

    :param kind: The kind of the scope holding it. One that awaits checks a swallowed
        cancellation against the task.
    """

    def leave(gen: Generator[object, None, object], exc: BaseException | None) -> bool:
        if exit_generator(gen, exc) and exc is not None:
            _refuse_swallow(exc, middleware, _cancelling() if kind.awaits else True)
        return False

    return leave


def _leaving_async(middleware: object) -> AsyncExit:
    """Return the exit for a middleware's async generator, as {py:func}`_leaving` does."""

    async def leave(gen: AsyncGenerator[object], exc: BaseException | None) -> bool:
        if await exit_async_generator(gen, exc) and exc is not None:
            _refuse_swallow(exc, middleware, _cancelling())
        return False

    return leave
