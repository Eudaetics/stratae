"""
Tests for awaitable: a sync or async callable made one that's awaited.

This test suite verifies the following behaviors:

- An async function, an object with an async `__call__`, a partial of an async function and a
  decorated coroutine function are each returned unchanged.
- A sync function becomes an async one giving its result, with its arguments passed through.
- The wrapper keeps the sync function's name, docstring and signature.

Typing:
- A sync or async function keeps its parameters and gives an awaitable of its result.
"""

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from functools import partial, wraps
from types import FunctionType
from typing import assert_type

from stratae.callables import AsyncFn, awaitable


async def _priced(order: int, /) -> str:
    """Price an order, asynchronously."""
    await asyncio.sleep(0)
    return f"order {order}"


def _named(order: int, /) -> str:
    """Name an order."""
    return f"order {order}"


class _Pricer:
    """An object whose call is async."""

    async def __call__(self, order: int, /) -> str:
        """Price an order."""
        await asyncio.sleep(0)
        return f"order {order}"


def _passing[**A, R](fn: Callable[A, R]) -> Callable[A, R]:
    """Wrap a function in a plain one that calls it, as a decorator would."""

    @wraps(fn)
    def call(*args: A.args, **kwargs: A.kwargs) -> R:
        return fn(*args, **kwargs)

    return call


def _added(a: int, /, b: int = 1, *, scale: int = 1) -> int:
    """Add two numbers, then scale them."""
    return (a + b) * scale


def test_async_functions_pass_through_unchanged() -> None:
    """
    Anything whose call gives a coroutine should be returned as it is.

    Given: An async function, an object with an async __call__, a partial of an async
        function, and an async function behind a plain decorator
    When: Each is made awaitable
    Then: Each is the same object
    """
    # Arrange
    pricer = _Pricer()
    bound: Callable[[], Awaitable[str]] = partial(_priced, 7)
    decorated = _passing(_priced)

    # Act / Assert
    assert awaitable(_priced) is _priced
    assert awaitable(pricer) is pricer
    assert awaitable(bound) is bound
    assert awaitable(decorated) is decorated


async def test_sync_functions_become_awaitable() -> None:
    """
    A sync function should become one whose call is awaited for its result.

    Given: A sync function taking positional, default and keyword-only arguments
    When: It's made awaitable, then called and awaited
    Then: Each call gives the sync function's result for its arguments
    """
    # Arrange
    added = awaitable(_added)

    # Act / Assert
    assert inspect.iscoroutinefunction(added)
    assert await added(2) == 3
    assert await added(2, 3, scale=10) == 50


def test_wrapper_keeps_name_and_signature() -> None:
    """
    The wrapper should keep the sync function's name, docstring and signature.

    Given: A sync function
    When: It's made awaitable
    Then: The wrapper's name, docstring and signature are the function's
    """
    # Act
    added = awaitable(_added)

    # Assert
    assert isinstance(added, FunctionType)
    assert added.__name__ == "_added"
    assert added.__doc__ == "Add two numbers, then scale them."
    assert inspect.signature(added) == inspect.signature(_added)


async def test_keeps_parameters_and_result() -> None:
    """
    A sync or async function should be typed as taking its parameters, giving its result.

    Given: A sync function and an async function, each taking an int and giving a str
    When: Each is made awaitable
    Then: Each is typed as an async callable taking an int and giving a str
    """
    # Act
    sync = awaitable(_named)
    async_ = awaitable(_priced)

    # Assert
    assert_type(sync, AsyncFn[[int], str])
    assert_type(async_, AsyncFn[[int], str])
    assert await sync(1) == await async_(1)
