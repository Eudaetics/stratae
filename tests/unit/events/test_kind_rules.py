"""
Unit tests for events' rules from a Kind's facts.

Events picks what differs between sync and async from whether a kind awaits, so a kind defined
by its facts is treated as the built-in kind with the same facts.

This test suite verifies the following behaviors:

- bind gives an async callable for an emitter whose kind awaits, and a sync one otherwise.
- wrap_handler defers a sync handler for middleware of a kind that awaits, and leaves it
  as it is for one that doesn't.
- Middleware.require takes only an async def for a kind that awaits, and only a sync
  function for one that doesn't.
"""

import asyncio
from inspect import iscoroutinefunction
from typing import Any

import pytest

from stratae.events import HandleCall, Middleware, PubSub, bind
from stratae.events.binding import Emitter
from stratae.events.handling import wrap_handler
from stratae.events.middleware import NO_HEADERS
from stratae.kind import Kind
from stratae.middleware import MiddlewareKindError


class _Order:
    def __init__(self, item: str) -> None:
        self.item = item


_order_placed = PubSub(_Order)

_AWAITS = Kind(awaits=True)
_DOESNT_AWAIT = Kind(awaits=False)


async def test_bind_follows_whether_the_kind_awaits() -> None:
    """
    Bind should give an async callable for an emitter whose kind awaits, and a sync one else.

    Given: An async call paired with a kind that awaits, and a sync call with one that doesn't
    When: Each is bound
    Then: The first is a coroutine function whose result is awaited, the second a plain one
    """
    # Arrange
    sent: list[str] = []

    async def emit_async(event: Any, payload: _Order, /) -> None:
        await asyncio.sleep(0)
        sent.append(f"async {payload.item}")

    def emit(event: Any, payload: _Order, /) -> None:
        sent.append(f"sync {payload.item}")

    # Act
    place_async = bind(_order_placed, Emitter(_AWAITS, emit_async))
    place = bind(_order_placed, Emitter(_DOESNT_AWAIT, emit))
    await place_async(_Order("lamp"))
    place(_Order("desk"))

    # Assert
    assert iscoroutinefunction(place_async)
    assert not iscoroutinefunction(place)
    assert sent == ["async lamp", "sync desk"]


async def test_wrap_handler_defers_for_a_kind_that_awaits() -> None:
    """
    A sync handler under middleware should be deferred for a kind that awaits, and not else.

    Given: A sync handler and a pass-through middleware of each kind
    When: wrap_handler builds the handler for a kind that awaits, and one that doesn't
    Then: The first is async and gives the handler's reply when awaited; the second is sync
    """

    # Arrange
    def shout(order: _Order) -> str:
        return order.item.upper()

    async def passing_async(call: HandleCall, next: Any) -> Any:
        return await next(call)

    def passing(call: HandleCall, next: Any) -> Any:
        return next(call)

    message = HandleCall(_order_placed, None, _Order("lamp"), NO_HEADERS)

    # Act
    deferred = wrap_handler(_order_placed, shout, None, None, (passing_async,), _AWAITS)
    direct = wrap_handler(_order_placed, shout, None, None, (passing,), _DOESNT_AWAIT)

    # Assert
    assert deferred.is_async is True
    assert await deferred(message) == "LAMP"
    assert direct.is_async is False
    assert direct(message) == "LAMP"


def test_middleware_require_follows_whether_the_kind_awaits() -> None:
    """
    Middleware.require should take only middleware a kind can run, by whether it awaits.

    Given: Middleware holding a sync function, and middleware holding an async def
    When: Each is required by a kind that awaits and one that doesn't
    Then: A kind that awaits refuses the sync one, and one that doesn't refuses the async one
    """

    # Arrange
    def passing(call: Any, next: Any) -> Any:
        return next(call)

    async def passing_async(call: Any, next: Any) -> Any:
        return await next(call)

    sync_middleware = Middleware(publish=(passing,))
    async_middleware = Middleware(publish=(passing_async,))

    # Act / Assert
    async_middleware.require("bus", _AWAITS)
    sync_middleware.require("bus", _DOESNT_AWAIT)
    with pytest.raises(MiddlewareKindError, match="must be an async def"):
        sync_middleware.require("bus", _AWAITS)
    with pytest.raises(MiddlewareKindError, match="must be a sync function"):
        async_middleware.require("bus", _DOESNT_AWAIT)
