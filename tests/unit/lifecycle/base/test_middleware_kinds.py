"""
Tests for what fits a scope's middleware types, checked by pyright as part of `just check`.

This test suite verifies the following behaviors:

- Generator and async generator functions fit their scopes' middleware types, whatever their
  parameter is named.
- A callable that only returns a generator fits the type, but is refused when the scope is
  built.
"""

import asyncio
from collections.abc import AsyncGenerator, Generator

import pytest

from stratae.lifecycle.exceptions import MiddlewareKindError
from stratae.lifecycle.scope import AsyncScope, AsyncScopeMiddleware, Scope, ScopeMiddleware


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
