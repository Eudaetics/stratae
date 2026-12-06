"""
Typing tests for stratae.messaging, checked by pyright and run by pytest.

Each `assert_type` checks an exact type. Each `# pyright: ignore[rule]` marks an expected type
error. Pyright runs over this file in strict mode with `reportUnnecessaryTypeIgnoreComment`, so
a marked line that stops being an error fails the check. Every line also runs under pytest.

This test suite verifies the following behaviors:

- pubsub and request give an Event typed by its payload and pattern, or a Signal when the
  payload is left out, and a request's pattern is typed by its reply.
- Each pattern meets Pattern of what it emits and takes, and no other.
- A request isn't taken where pub/sub is, nor a request of another reply, even a subtype of
  it: a request is invariant in its reply.
- An event and a signal never stand in for each other.
- An event is invariant in its payload: it can't be widened, or given another payload.
- pubsub's events are typed by their delivery mode, a user's own included, and a value that
  isn't a mode is refused, as is a mode on a request.
- An owner taking any delivery mode takes each, and one taking Transactional refuses Immediate.
- Events and signals are Named, so a registry holds both, and a registry gives a read-only map
  typed by its key and call.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from types import NoneType
from typing import assert_type

import pytest

from stratae.messaging.event import (
    DeliveryMode,
    Event,
    Immediate,
    Pattern,
    PubSub,
    Request,
    Signal,
    Transactional,
    pubsub,
    request,
)
from stratae.messaging.registry import Named, Registry


class _Order:
    """A payload and a reply."""


class _SpecialOrder(_Order):
    """A subtype of the reply."""


class _Invoice:
    """Another reply."""


class _PlaceOrder:
    """A request's payload."""


@dataclass(frozen=True, slots=True)
class _Scheduled:
    """A user's own delivery mode."""

    @property
    def label(self) -> str:
        """How the mode reads."""
        return "scheduled"


def _takes_any_mode[Payload](
    event: Event[Payload, PubSub[DeliveryMode]], /
) -> Event[Payload, PubSub[DeliveryMode]]:
    """Take a pub/sub event of any delivery mode."""
    return event


def _takes_transactional[Payload](
    event: Event[Payload, PubSub[Transactional]], /
) -> Event[Payload, PubSub[Transactional]]:
    """Take a transactional pub/sub event, as a due time would."""
    return event


def _takes_pubsub[Payload](event: Event[Payload, PubSub], /) -> Event[Payload, PubSub]:
    """Take a pub/sub event, as an owner carrying pub/sub only would."""
    return event


def _takes_order_request[Payload](
    event: Event[Payload, Request[_Order]], /
) -> Event[Payload, Request[_Order]]:
    """Take a request replying an _Order."""
    return event


def _takes_signal(signal: Signal[PubSub], /) -> Signal[PubSub]:
    """Take a pub/sub signal."""
    return signal


def _emit[Payload](event: Event[Payload, PubSub], payload: Payload, /) -> Payload:
    """Take an event and a payload of it, as an emit would."""
    return payload


def test_factories_are_typed() -> None:
    """
    Pubsub and request should give an event or signal typed by its payload and pattern.

    Given: Each form of pubsub and request
    When: Each is called
    Then: Its type is exact
    """
    # Act / Assert
    assert_type(pubsub(_Order), Event[_Order, PubSub])
    assert_type(pubsub(name="tick"), Signal[PubSub])
    assert_type(request(_PlaceOrder, reply=_Order), Event[_PlaceOrder, Request[_Order]])
    assert_type(request(_PlaceOrder), Event[_PlaceOrder, Request[None]])
    assert_type(request(name="ping", reply=_Order), Signal[Request[_Order]])
    assert_type(request(name="flush"), Signal[Request[None]])
    assert_type(Request(), Request[None])
    assert_type(Request(None), Request[None])
    assert_type(Request(_Order), Request[_Order])


def test_patterns_meet_only_their_protocol() -> None:
    """
    Each pattern should meet Pattern of what it emits and takes, and no other.

    Given: A PubSub, a request replying _Order, and a request without a reply
    When: Each is assigned to a Pattern of its emits and result, and PubSub to another
    Then: Pyright accepts its own, refuses the other, and each emits what it says
    """
    # Arrange
    pubsub_pattern: Pattern[None, None] = PubSub()
    order_pattern: Pattern[_Order, _Order] = Request(reply=_Order)
    no_reply: Pattern[None, None] = Request()
    wrong: Pattern[_Order, _Order] = PubSub()  # pyright: ignore[reportAssignmentType]

    # Act / Assert
    assert (pubsub_pattern.emits, order_pattern.emits, no_reply.emits) == (
        NoneType,
        _Order,
        NoneType,
    )
    assert wrong.emits is NoneType


def test_a_request_is_not_pubsub_nor_another_reply() -> None:
    """
    A request should be refused where pub/sub is taken, and where another reply is.

    Given: Functions taking a pub/sub event, and a request replying _Order
    When: Requests of each reply are passed to them
    Then: A request isn't pub/sub, nor of another reply, even a subtype of it
    """
    # Arrange
    placed = pubsub(_Order)
    priced = request(_PlaceOrder, reply=_Order)
    invoiced = request(_PlaceOrder, reply=_Invoice)
    special = request(_PlaceOrder, reply=_SpecialOrder)

    # Act / Assert
    assert _takes_pubsub(placed) is placed
    assert _takes_pubsub(priced) is priced  # pyright: ignore[reportArgumentType]
    assert _takes_order_request(priced) is priced
    assert _takes_order_request(invoiced) is invoiced  # pyright: ignore[reportArgumentType]
    assert _takes_order_request(special) is special  # pyright: ignore[reportArgumentType]


def test_events_and_signals_stay_apart() -> None:
    """
    An event and a signal should never stand in for each other.

    Given: Functions taking a pub/sub event and a pub/sub signal
    When: Each is given the other kind
    Then: Both are refused
    """
    # Arrange
    placed = pubsub(_Order)
    tick = pubsub(name="tick")

    # Act / Assert
    assert _takes_signal(tick) is tick
    assert _takes_signal(placed) is placed  # pyright: ignore[reportArgumentType]
    assert _takes_pubsub(tick) is tick  # pyright: ignore[reportArgumentType]


def test_an_event_is_invariant_in_its_payload() -> None:
    """
    An event should not be widened, nor given a payload of another type.

    Given: A pub/sub event of _Order
    When: It's assigned to an event of object, and emitted with a string
    Then: Both are refused, and an _Order is taken
    """
    # Arrange
    placed = pubsub(_Order)
    order = _Order()

    # Act / Assert
    wider: Event[object, PubSub] = placed  # pyright: ignore[reportAssignmentType]
    assert wider is placed
    assert _emit(placed, order) is order
    assert _emit(placed, "not an order") == "not an order"  # pyright: ignore[reportArgumentType]


def test_modes_type_their_events() -> None:
    """
    Pubsub should type its event by the delivery mode it's given, a user's own included.

    Given: pubsub with no mode, Transactional, and a user's own mode
    When: Each is called, with and without a payload
    Then: Each event and signal is typed by its mode
    """
    # Act / Assert
    assert_type(pubsub(_Order), Event[_Order, PubSub[Immediate]])
    assert_type(pubsub(_Order, mode=Transactional()), Event[_Order, PubSub[Transactional]])
    assert_type(pubsub(name="tick", mode=Transactional()), Signal[PubSub[Transactional]])
    assert_type(pubsub(_Order, mode=_Scheduled()), Event[_Order, PubSub[_Scheduled]])
    assert_type(PubSub(), PubSub[Immediate])
    assert_type(Request().mode, Immediate)


def test_owners_take_events_by_mode() -> None:
    """
    An owner should take the modes its parameter names, and refuse the rest.

    Given: An owner taking any mode, and one taking Transactional only
    When: Each is given an immediate and a transactional event
    Then: The first takes both, and the second refuses the immediate one
    """
    # Arrange
    placed = pubsub(_Order)
    stored = pubsub(_Order, mode=Transactional())

    # Act / Assert
    assert _takes_any_mode(placed) is placed
    assert _takes_any_mode(stored) is stored
    assert _takes_transactional(stored) is stored
    assert _takes_transactional(placed) is placed  # pyright: ignore[reportArgumentType]


def test_only_modes_are_modes() -> None:
    """
    A value that isn't a delivery mode should be refused, and so should a mode on a request.

    Given: pubsub and request
    When: pubsub is given a string as its mode, and request is given a mode
    Then: Both are type errors, and request also refuses the mode when called
    """
    # Act / Assert
    assert pubsub(_Order, mode="later").pattern.mode == "later"  # pyright: ignore[reportArgumentType]
    with pytest.raises(TypeError, match="mode"):
        request(_PlaceOrder, mode=Transactional())  # pyright: ignore[reportCallIssue]


def test_events_and_signals_are_named() -> None:
    """
    Events and signals should meet Named, and a registry should be typed by its key and call.

    Given: A pub/sub event, a request signal, and a registry of str keys and int calls
    When: Each is assigned to Named, and the registry is given each kind and read
    Then: Both are taken, its handlers are a typed read-only map, and a wrong key or call is
        refused
    """
    # Arrange
    placed: Named = pubsub(_Order)
    ping: Named = request(name="ping", reply=_Order)
    registry = Registry[str, int]()

    # Act
    registry.register(placed, "count", 1)
    registry.register(ping, "count", 2)
    registry.register(placed, 3, 3)  # pyright: ignore[reportArgumentType]
    registry.register(placed, "total", "four")  # pyright: ignore[reportArgumentType]

    # Assert
    assert_type(registry.handlers(placed), Mapping[str, int])
    assert registry.handlers(placed) == {"count": 1, 3: 3, "total": "four"}
    assert registry.handlers(ping) == {"count": 2}
    unregistered = registry.handlers(pubsub(name="other"))
    unregistered["count"] = 5  # pyright: ignore[reportIndexIssue]
    assert unregistered == {"count": 5}
