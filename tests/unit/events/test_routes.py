"""
Unit tests for Routes.

This test suite verifies the following behaviors:

- Empty routes hold no route for any event.
- Adding an event's route gives new routes holding it and its config; the old ones don't change.
- Adding it again with an equal config gives the same routes back.
- Adding or reading it with a different config raises ValueError naming the event and the
  config's type, and leaves the routes as they were.
- Routes are immutable.
"""

import dataclasses
from typing import Any

import pytest

from stratae.events import PubSub
from stratae.events.routes import Routes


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
    assert dict(both.by_event) == {_placed: "to orders", _shipped: "to shipping"}
    assert dict(both.configs) == {_placed: "orders", _shipped: "shipping"}
    assert dict(first.by_event) == {_placed: "to orders"}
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
    assert dict(routes.by_event) == {_placed: "to orders"}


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
