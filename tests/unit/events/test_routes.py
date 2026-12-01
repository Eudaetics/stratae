"""
Unit tests for Routes.

This test suite verifies the following behaviors:

- Empty routes hold no route for any event.
- Adding an event's route gives new routes holding its config and route; the old ones don't
  change.
- Adding it again with an equal config gives the same routes back.
- Adding or reading it with a different config raises ValueError naming the event and the
  config's type, and leaves the routes as they were.
- Routes are immutable.
- emit_on sends a payload on a route under the config the route makes from it, the same for
  every payload or its own, and runs nothing until it's awaited.
- An error making a payload's config is raised when the emit is awaited, not when it's called,
  and nothing is sent.
- raising gives an awaitable that raises its error when awaited.
"""

import asyncio
import dataclasses
from collections.abc import Callable
from typing import Any

import pytest

from stratae.events import EnvelopeFactory, PubSub
from stratae.events.envelope import Envelope
from stratae.events.pipeline import Outgoing, Publishing
from stratae.events.routes import Outbound, Routes, emit_on, raising
from stratae.kind import ASYNC


class _Placed:
    pass


class _Shipped:
    pass


_placed = PubSub(_Placed)
_shipped = PubSub(_Shipped)

type _Table = Routes[PubSub[Any, Any], str, str]

_EMPTY: _Table = Routes()


def test_empty_routes_hold_none():
    """
    Empty routes should hold no route for any event.

    Given: Empty routes
    When: An event's route is read
    Then: There's none
    """
    # Arrange
    routes: _Table = Routes()

    # Assert
    assert routes.routed(_placed, "orders") is None
    assert dict(routes.by_event) == {}


def test_adding_gives_new_routes():
    """
    Adding a route should give new routes holding it, leaving the old ones as they were.

    Given: Routes holding one event's route
    When: Another event's route is added
    Then: The new routes hold both routes and configs; the old ones hold only the first
    """
    # Arrange
    first: _Table = _EMPTY.adding(_placed, "orders", "to orders")

    # Act
    both = first.adding(_shipped, "shipping", "to shipping")

    # Assert
    assert dict(both.by_event) == {
        _placed: ("orders", "to orders"),
        _shipped: ("shipping", "to shipping"),
    }
    assert dict(first.by_event) == {_placed: ("orders", "to orders")}
    assert both.routed(_shipped, "shipping") == "to shipping"


def test_adding_an_equal_config_gives_the_same_routes():
    """
    Adding an event's route again with an equal config should change nothing.

    Given: Routes holding an event's route
    When: It's added again with an equal config and another route
    Then: The same routes come back, still holding the first route
    """
    # Arrange
    routes: _Table = _EMPTY.adding(_placed, "orders", "to orders")

    # Act
    again = routes.adding(_placed, "orders", "another")

    # Assert
    assert again is routes
    assert routes.routed(_placed, "orders") == "to orders"


def test_a_different_config_is_refused():
    """
    An event routed with one config should refuse another.

    Given: Routes holding an event's route
    When: It's added or read with a different config
    Then: ValueError names the event and the config's type, and the routes don't change
    """
    # Arrange
    routes: _Table = _EMPTY.adding(_placed, "orders", "to orders")
    message = r"'_Placed' is already routed to another str; give each event one route"

    # Act / Assert
    with pytest.raises(ValueError, match=message):
        routes.adding(_placed, "audit", "to audit")
    with pytest.raises(ValueError, match=message):
        routes.routed(_placed, "audit")
    assert dict(routes.by_event) == {_placed: ("orders", "to orders")}


def test_routes_are_immutable():
    """
    Routes should be immutable.

    Given: Empty routes
    When: A field is assigned
    Then: FrozenInstanceError is raised
    """
    # Arrange
    routes: _Table = Routes()

    # Act / Assert
    with pytest.raises(dataclasses.FrozenInstanceError):
        routes.by_event = {}  # pyright: ignore[reportAttributeAccessIssue]


class _Order:
    def __init__(self, key: str) -> None:
        self.key = key


_order_placed = PubSub(_Order)


def _route(sent: list[tuple[str, str]], configure: Callable[[_Order], str]) -> Outbound[str]:
    """Return a route recording each message's config and payload key as it's sent."""

    async def send(message: Outgoing[str, Envelope]) -> None:
        await asyncio.sleep(0)
        sent.append((message.config, message.payload.key))

    return Outbound(send, frozenset(), configure)


_PUBLISHING: Publishing[str, Envelope] = Publishing((), ASYNC)


async def test_emit_on_sends_under_a_fixed_config():
    """
    emit_on should send on a route under its fixed config, once awaited.

    Given: A route whose every message is published under one config
    When: A payload is emitted on it, and the result awaited
    Then: Nothing is sent until it's awaited; then the message is sent under that config
    """
    # Arrange
    sent: list[tuple[str, str]] = []
    route = _route(sent, lambda _: "orders")

    # Act
    emitted = emit_on(_PUBLISHING, EnvelopeFactory(), route, _order_placed, _Order("a"))
    before = list(sent)
    await emitted

    # Assert
    assert before == []
    assert sent == [("orders", "a")]


async def test_emit_on_makes_a_config_per_payload():
    """
    emit_on should send each payload under the config its route makes from it.

    Given: A route making each message's config from its payload
    When: Two payloads are emitted on it
    Then: Each is sent under its own config
    """
    # Arrange
    sent: list[tuple[str, str]] = []
    route = _route(sent, lambda order: f"orders.{order.key}")

    # Act
    await emit_on(_PUBLISHING, EnvelopeFactory(), route, _order_placed, _Order("a"))
    await emit_on(_PUBLISHING, EnvelopeFactory(), route, _order_placed, _Order("b"))

    # Assert
    assert sent == [("orders.a", "a"), ("orders.b", "b")]


async def test_emit_on_raises_a_config_error_when_awaited():
    """
    An error making a payload's config should be raised when the emit is awaited.

    Given: A route whose config function raises
    When: A payload is emitted on it
    Then: The call returns; awaiting it raises the error, and nothing is sent
    """
    # Arrange
    sent: list[tuple[str, str]] = []

    def no_key(order: _Order) -> str:
        raise KeyError(order.key)

    route = _route(sent, no_key)

    # Act
    emitted = emit_on(_PUBLISHING, EnvelopeFactory(), route, _order_placed, _Order("a"))

    # Assert
    with pytest.raises(KeyError, match="a"):
        await emitted
    assert sent == []


async def test_raising_raises_when_awaited():
    """
    The awaitable raising gives should raise its error when awaited.

    Given: An error
    When: raising wraps it, and the result is awaited
    Then: Making it raises nothing; awaiting it raises the error
    """
    # Arrange
    awaitable = raising(LookupError("no route"))

    # Act / Assert
    with pytest.raises(LookupError, match="no route"):
        await awaitable
