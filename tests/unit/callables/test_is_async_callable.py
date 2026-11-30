"""
Tests for is_async_callable: whether calling something gives a coroutine.

This test suite verifies the following behaviors:

True for:
- Async functions, and async methods bound or not.
- Objects whose class defines `async def __call__`.
- Functions marked with `inspect.markcoroutinefunction`.
- Plain `functools.wraps` decorators hiding a coroutine function, even one that runs it to a
  value: what the decorator returns is only known when it's called.
- `functools.partial` objects of any of these, nested or not.

False for:
- Sync functions, and sync methods bound or not.
- Objects whose class defines a sync `__call__`.
- `functools.partial` objects of any of these.
- Classes, including a class whose instances have `async def __call__`, and partials of one.
- Async generator functions.
- Plain decorators hiding a generator function of either kind, such as `@contextmanager`.

Typing:
- It narrows its argument to AsyncFn when true, and to SyncFn when false.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from contextlib import asynccontextmanager, contextmanager
from functools import partial, wraps
from inspect import markcoroutinefunction
from typing import Any, assert_type

import pytest

from stratae.callables import AsyncFn, SyncFn, is_async_callable


async def _async_function() -> int:
    await asyncio.sleep(0)
    return 1


def _sync_function() -> int:
    return 1


async def _async_generator() -> AsyncGenerator[int]:
    await asyncio.sleep(0)
    yield 1


def _marked() -> Awaitable[int]:
    return _async_function()


markcoroutinefunction(_marked)


def _passthrough(fn: Callable[..., Any]) -> Callable[..., Any]:
    @wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        return fn(*args, **kwargs)

    return wrapper


@wraps(_async_function)
def _run_to_value() -> int:
    return asyncio.run(_async_function())


@contextmanager
def _context() -> Generator[int]:
    yield 1


@asynccontextmanager
async def _async_context() -> AsyncGenerator[int]:
    await asyncio.sleep(0)
    yield 1


class _Methods:
    async def async_method(self) -> int:
        await asyncio.sleep(0)
        return 1

    def sync_method(self) -> int:
        return 1


class _AsyncCall:
    async def __call__(self) -> int:
        await asyncio.sleep(0)
        return 1


class _SyncCall:
    def __call__(self) -> int:
        return 1


_ASYNC: dict[str, Callable[..., Any]] = {
    "async function": _async_function,
    "bound async method": _Methods().async_method,
    "unbound async method": _Methods.async_method,
    "object with async __call__": _AsyncCall(),
    "marked function": _marked,
    "partial of an async function": partial(_async_function),
    "partial of a bound async method": partial(_Methods().async_method),
    "partial of an object with async __call__": partial(_AsyncCall()),
    "partial of a partial of an object with async __call__": partial(partial(_AsyncCall())),
    "partial of a marked function": partial(_marked),
    "decorator hiding an async function": _passthrough(_async_function),
    "partial of a decorator hiding an async function": partial(_passthrough(_async_function)),
    "decorator running a hidden async function to a value": _run_to_value,
}

_SYNC: dict[str, Callable[..., Any]] = {
    "sync function": _sync_function,
    "bound sync method": _Methods().sync_method,
    "unbound sync method": _Methods.sync_method,
    "object with sync __call__": _SyncCall(),
    "partial of a sync function": partial(_sync_function),
    "partial of a bound sync method": partial(_Methods().sync_method),
    "partial of an object with sync __call__": partial(_SyncCall()),
    "class": _SyncCall,
    "class whose instances have async __call__": _AsyncCall,
    "partial of a class whose instances have async __call__": partial(_AsyncCall),
    "async generator function": _async_generator,
    "contextmanager function": _context,
    "asynccontextmanager function": _async_context,
    "decorator hiding an async generator function": _passthrough(_async_generator),
}


@pytest.mark.parametrize("fn", list(_ASYNC.values()), ids=list(_ASYNC))
def test_true_when_calling_gives_a_coroutine(fn: Callable[..., Any]):
    """
    is_async_callable should be true for anything whose call gives a coroutine.

    Given: An async callable of one kind
    When: It's inspected
    Then: It reads as async
    """
    assert is_async_callable(fn)


@pytest.mark.parametrize("fn", list(_SYNC.values()), ids=list(_SYNC))
def test_false_when_calling_gives_no_coroutine(fn: Callable[..., Any]):
    """
    is_async_callable should be false for anything whose call gives no coroutine.

    A class builds an instance, whatever its instances' __call__ is, and an async generator
    function gives an async generator.

    Given: A callable of one kind whose call gives no coroutine
    When: It's inspected
    Then: It reads as sync
    """
    assert not is_async_callable(fn)


def _kind(fn: SyncFn[[], int] | AsyncFn[[], int]) -> str:
    """Return which way is_async_callable narrows `fn`, asserting each branch's type."""
    if is_async_callable(fn):
        assert_type(fn, AsyncFn[[], int])
        return "async"
    assert_type(fn, SyncFn[[], int])
    return "sync"


@pytest.mark.parametrize(
    ("fn", "kind"), [(_async_function, "async"), (_sync_function, "sync")], ids=["async", "sync"]
)
def test_narrows_both_ways(fn: SyncFn[[], int] | AsyncFn[[], int], kind: str):
    """
    is_async_callable should narrow its argument to AsyncFn when true, and to SyncFn when false.

    Given: A callable typed as giving an int or an awaitable of one
    When: It's inspected
    Then: Type checkers see the async form where it's true, and the sync form where it's false
    """
    assert _kind(fn) == kind
