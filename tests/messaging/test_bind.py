"""
Unit tests for bind.

This test suite verifies the following behaviors:

- A function bound to Events.emit emits through it: a pub/sub event runs every receiver and
  returns None, and a request returns its reply.
- A function bound to AsyncEvents.emit returns a coroutine that does the same.
- A factory builds the payload from the bound function's arguments, sync or async, and an async
  factory is awaited.
- A bound function shows the factory's parameters and the event's reply type, or one payload
  parameter named after the event with no factory.
- An async factory bound to a sync emit is refused when it's bound.
- A factory decorated with Events.emits emits through Events.
- A sync or async factory decorated with AsyncEvents.emits emits through AsyncEvents.
"""

import asyncio
import inspect
from dataclasses import dataclass

import pytest

from stratae.messaging import AsyncEvents, Events, bind, pubsub, request


@dataclass(frozen=True, slots=True)
class _OrderPlaced:
    """A payload."""

    order_id: int


@dataclass(frozen=True, slots=True)
class _PlaceOrder:
    """A request's payload."""

    order_id: int


_PLACED = pubsub(_OrderPlaced, name="orders.placed")
_PLACE = request(_PlaceOrder, reply=int)


def _placed(order_id: int) -> _OrderPlaced:
    """Make an order placed."""
    return _OrderPlaced(order_id)


async def _placed_later(order_id: int) -> _OrderPlaced:
    """Make an order placed, after yielding to the loop."""
    await asyncio.sleep(0)
    return _OrderPlaced(order_id)


def test_a_bound_function_emits_through_events() -> None:
    """
    A function bound to Events.emit should emit through it.

    Given: Two receivers of a pub/sub event and a responder of a request, on Events
    When: Each event's bound function is called
    Then: Both receivers got the order and the pub/sub one returned None; the request returned
        the reply
    """
    # Arrange
    events = Events()
    received: list[_OrderPlaced] = []
    events.register(_PLACED, received.append)
    events.register(_PLACED, lambda order: received.append(order))
    events.register(_PLACE, lambda asked: asked.order_id * 10)
    place, placed = bind(_PLACE, events.emit), bind(_PLACED, events.emit)
    order = _OrderPlaced(1)

    # Act
    announced = placed(order)
    reply = place(_PlaceOrder(4))

    # Assert
    assert announced is None
    assert received == [order, order]
    assert reply == 40


async def test_a_bound_function_emits_through_async_events() -> None:
    """
    A function bound to AsyncEvents.emit should return a coroutine that emits through it.

    Given: A receiver of a pub/sub event and an async responder of a request, on AsyncEvents
    When: Each event's bound function is called and awaited
    Then: The receiver got the order and the pub/sub one gave None; the request gave the reply
    """
    # Arrange
    events = AsyncEvents()
    received: list[_OrderPlaced] = []

    async def price(asked: _PlaceOrder, /) -> int:
        await asyncio.sleep(0)
        return asked.order_id * 10

    events.register(_PLACED, received.append)
    events.register(_PLACE, price)
    place, placed = bind(_PLACE, events.emit), bind(_PLACED, events.emit)
    order = _OrderPlaced(1)

    # Act
    announced = await placed(order)
    reply = await place(_PlaceOrder(4))

    # Assert
    assert announced is None
    assert received == [order]
    assert reply == 40


async def test_each_overload_binds_and_emits() -> None:
    """
    A factory should build the payload from the bound function's arguments.

    Given: A sync factory bound to Events.emit and to AsyncEvents.emit, and an async factory
        bound to AsyncEvents.emit
    When: Each bound function is called with an order id
    Then: Each receiver got the order the factory built
    """
    # Arrange
    events, async_events = Events(), AsyncEvents()
    received: list[_OrderPlaced] = []
    events.register(_PLACED, received.append)
    async_events.register(_PLACED, received.append)
    built = bind(_PLACED, events.emit, factory=_placed)
    awaited = bind(_PLACED, async_events.emit, factory=_placed)
    built_later = bind(_PLACED, async_events.emit, factory=_placed_later)

    # Act
    built(1)
    await awaited(2)
    await built_later(order_id=3)

    # Assert
    assert received == [_OrderPlaced(1), _OrderPlaced(2), _OrderPlaced(3)]


def test_a_bound_function_shows_its_signature() -> None:
    """
    A bound function should show the factory's parameters and the event's reply type.

    Given: A request bound with a factory, and a pub/sub event bound without one
    When: Each bound function's signature, name and docstring are read
    Then: The first shows the factory's parameters, name and docstring and the reply type; the
        second takes one payload, returns None, and is named after the event
    """
    # Arrange
    events = Events()

    def place_order(order_id: int) -> _PlaceOrder:
        """Place an order."""
        return _PlaceOrder(order_id)

    # Act
    place = bind(_PLACE, events.emit, factory=place_order)
    placed = bind(_PLACED, events.emit)

    # Assert
    assert str(inspect.signature(place)) == "(order_id: int) -> int"
    assert (place.__name__, place.__doc__) == ("place_order", "Place an order.")
    payload = inspect.signature(placed).parameters["payload"]
    assert (payload.kind, payload.annotation) == (inspect.Parameter.POSITIONAL_ONLY, _OrderPlaced)
    assert inspect.signature(placed).return_annotation is None
    assert (placed.__name__, placed.__doc__) == ("orders.placed", None)


def test_an_async_factory_on_a_sync_emit_is_refused() -> None:
    """
    An async factory bound to a sync emit should be refused when it's bound.

    Given: An async factory and Events.emit
    When: They're bound
    Then: A TypeError says a sync emitter needs a sync factory
    """
    # Arrange
    events = Events()

    # Act
    with pytest.raises(TypeError) as caught:
        bind(_PLACED, events.emit, factory=_placed_later)  # pyright: ignore[reportCallIssue, reportArgumentType]

    # Assert
    assert str(caught.value) == (
        f"a sync emitter needs a sync factory; bind an async emitter to use {_placed_later!r}"
    )


def test_emits_binds_through_events() -> None:
    """
    A factory decorated with Events.emits should emit through Events.

    Given: A responder of a request on Events, and a factory decorated with emits for it
    When: The decorated function is called
    Then: It returns the responder's reply
    """
    # Arrange
    events = Events()
    events.register(_PLACE, lambda asked: asked.order_id * 10)

    @events.emits(_PLACE)
    def place(order_id: int) -> _PlaceOrder:
        return _PlaceOrder(order_id)

    # Act
    reply = place(4)

    # Assert
    assert reply == 40


async def test_emits_binds_through_async_events() -> None:
    """
    A sync or async factory decorated with AsyncEvents.emits should emit through AsyncEvents.

    Given: A responder of a request on AsyncEvents, and a sync and an async factory decorated
        with emits for it
    When: Each decorated function is awaited
    Then: Each returns the responder's reply
    """
    # Arrange
    events = AsyncEvents()
    events.register(_PLACE, lambda asked: asked.order_id * 10)

    @events.emits(_PLACE)
    def place(order_id: int) -> _PlaceOrder:
        return _PlaceOrder(order_id)

    @events.emits(_PLACE)
    async def place_later(order_id: int) -> _PlaceOrder:
        await asyncio.sleep(0)
        return _PlaceOrder(order_id)

    # Act
    replies = (await place(4), await place_later(5))

    # Assert
    assert replies == (40, 50)
