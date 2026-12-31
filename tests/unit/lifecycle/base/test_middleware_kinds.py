"""
Static typing tests for a scope's middleware kinds, checked by pyright as part of `just check`.

Each test also runs, so a wrong runtime value fails too, but its purpose is the
`assert_type` calls: pyright fails the check if a narrowed type drifts.

This test suite verifies the following behaviors:

Middleware kinds:
- Each kind's guard narrows a middleware to its kind when true, and to the other kind when
  false.
- Generator and async generator functions fit their scopes' middleware types, whatever their
  parameter is named.
- A callable that only returns a generator fits the type, but is refused when the scope is
  built.
"""

import asyncio
from collections.abc import AsyncGenerator, Generator
from typing import assert_type

import pytest

from stratae.lifecycle._middleware import (
    AsyncGeneratorFn,
    GeneratorFn,
    _gives_async_generator,  # pyright: ignore[reportPrivateUsage]
    _gives_generator,  # pyright: ignore[reportPrivateUsage]
)
from stratae.lifecycle.exceptions import MiddlewareKindError
from stratae.lifecycle.scope import AsyncScope, AsyncScopeMiddleware, Scope, ScopeMiddleware


def _sync(scope: AsyncScope) -> Generator[None]:
    yield


async def _async(scope: AsyncScope) -> AsyncGenerator[None]:
    await asyncio.sleep(0)
    yield


def _generator_kinds(middleware: tuple[AsyncScopeMiddleware, ...]) -> list[bool]:
    """Return whether each middleware is a generator function, asserting each branch's type."""
    found: list[bool] = []
    for item in middleware:
        if _gives_generator(item):
            assert_type(item, GeneratorFn[AsyncScope])
            found.append(True)
        else:
            assert_type(item, AsyncGeneratorFn[AsyncScope])
            found.append(False)
    return found


def _async_generator_kinds(middleware: tuple[AsyncScopeMiddleware, ...]) -> list[bool]:
    """Return whether each middleware is an async one, asserting each branch's type."""
    found: list[bool] = []
    for item in middleware:
        if _gives_async_generator(item):
            assert_type(item, AsyncGeneratorFn[AsyncScope])
            found.append(True)
        else:
            assert_type(item, GeneratorFn[AsyncScope])
            found.append(False)
    return found


def test_generator_guard_narrows_both_branches() -> None:
    """
    _gives_generator should narrow a middleware to a generator function, or else an async one.

    Given: An async scope's middleware, sync and async
    When: Each is checked for a generator function
    Then: The true branch is a generator function, and the false branch an async one
    """
    # Act
    found = _generator_kinds((_sync, _async))

    # Assert
    assert found == [True, False]


def test_async_generator_guard_narrows_both_branches() -> None:
    """
    _gives_async_generator should narrow a middleware to its kind, or else the sync kind.

    Given: An async scope's middleware, sync and async
    When: Each is checked for an async generator function
    Then: The true branch is an async generator function, and the false branch a sync one
    """
    # Act
    found = _async_generator_kinds((_sync, _async))

    # Assert
    assert found == [False, True]


def test_generator_functions_fit_whatever_their_parameter_is_named() -> None:
    """
    Generator functions should fit their scopes' middleware types, however the scope is named.

    Given: Generator functions taking the scope under names other than `scope`
    When: They're given as middleware
    Then: They type-check, and the scopes are built
    """

    # Arrange
    def sync_mw(current: Scope) -> Generator[None]:
        yield

    def sync_in_async(s: AsyncScope) -> Generator[None]:
        yield

    async def async_mw(unit: AsyncScope) -> AsyncGenerator[None]:
        await asyncio.sleep(0)
        yield

    # Act
    sync_scope = Scope("work", middleware=(sync_mw,))
    async_scope = AsyncScope("work", middleware=(sync_in_async, async_mw))
    sync_typed: ScopeMiddleware = sync_mw
    async_typed: tuple[AsyncScopeMiddleware, ...] = (sync_in_async, async_mw)

    # Assert
    assert sync_scope.middleware == (sync_typed,)
    assert async_scope.middleware == async_typed


def test_a_callable_returning_a_generator_fits_but_is_refused() -> None:
    """
    A callable that only returns a generator should type-check as middleware, but be refused.

    Given: A lambda returning a generator function's generator
    When: It's given as a scope's middleware
    Then: The scope refuses it with MiddlewareKindError when it's built
    """

    # Arrange
    def entered(scope: Scope) -> Generator[None]:
        yield

    # Act / Assert
    with pytest.raises(
        MiddlewareKindError, match=r"^middleware must be a generator function, not "
    ):
        Scope("work", middleware=(lambda scope: entered(scope),))
