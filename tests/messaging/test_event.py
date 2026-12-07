"""
Unit tests for patterns, events and signals.

This test suite verifies the following behaviors:

- A request emits its reply, or None without one, and pub/sub emits None.
- A request answers and pub/sub doesn't, and neither is local only.
- returned takes what an attached function returns.
- Patterns are equal and hash alike when built from the same parts.
- Patterns are frozen.
- pubsub and request make an event of a payload, named after it unless given a name.
- pubsub and request make a signal when the payload is left out, and refuse one with no name.
- request takes a reply, replying None without one.
- Events and signals are equal and hash alike when built from the same parts, and frozen.
- Events and signals print as the parts they were made from.
- takes takes a payload of the event.
- Immediate and Transactional are delivery modes, labelled by name, and frozen values.
- PubSub is immediate unless given a mode, which may be a user's own, and a request is always
  immediate.
- pubsub makes an event or signal of the mode it's given.
- The package exports the event and pattern names.
"""

from dataclasses import FrozenInstanceError, dataclass
from types import NoneType

import pytest

import stratae.messaging
from stratae.messaging import envelope, event, observer
from stratae.messaging.event import (
    Event,
    Immediate,
    PubSub,
    Request,
    Signal,
    Transactional,
    pubsub,
    request,
)


class _Order:
    """A reply type."""


class _Invoice:
    """Another reply type."""


class _OrderPlaced:
    """A payload."""


@dataclass(frozen=True, slots=True)
class _Scheduled:
    """A user's own delivery mode."""

    @property
    def label(self) -> str:
        """How the mode reads."""
        return "scheduled"


def test_request_emits_its_reply() -> None:
    """
    A request should emit its reply, given by keyword or position.

    Given: A request with a reply of _Order
    When: Its emits is read
    Then: It's _Order
    """
    # Act / Assert
    assert Request(reply=_Order).emits is _Order
    assert Request(_Order).emits is _Order


def test_request_without_a_reply_emits_none() -> None:
    """
    A request made without a reply, or with None, should emit None.

    Given: A request with no reply, and one with None
    When: Its emits is read, and they're compared
    Then: It's NoneType, and both equal a request replying NoneType
    """
    # Act / Assert
    assert Request().emits is NoneType
    assert Request() == Request(reply=NoneType)
    assert Request(None) == Request()


def test_pubsub_emits_nothing() -> None:
    """
    Pub/sub should emit None.

    Given: A PubSub
    When: Its emits is read
    Then: It's NoneType
    """
    # Act / Assert
    assert PubSub().emits is NoneType


def test_request_answers_and_pubsub_does_not() -> None:
    """
    A request should answer, and pub/sub shouldn't.

    Given: A request and a PubSub
    When: Each one's answers is read
    Then: The request answers, and the PubSub doesn't
    """
    # Act / Assert
    assert Request(reply=_Order).answers
    assert not PubSub().answers


def test_neither_is_local_only() -> None:
    """
    Neither a request nor pub/sub should be local only.

    Given: A request and a PubSub
    When: Each one's local_only is read
    Then: Neither is local only
    """
    # Act / Assert
    assert not Request(reply=_Order).local_only
    assert not PubSub().local_only


def test_returned_takes_a_result() -> None:
    """
    Returned should take what an attached function returns, and return nothing.

    Given: A PubSub and a request replying _Order
    When: returned is called with None and an _Order
    Then: Each returns None
    """
    # Act / Assert
    assert PubSub().returned(None) is None
    assert Request(reply=_Order).returned(_Order()) is None


def test_patterns_are_values() -> None:
    """
    Patterns built from the same parts should be equal and hash alike, and be frozen.

    Given: Two of each pattern, and a request of another reply
    When: They're compared, hashed and put in a set, and a reply is assigned
    Then: Same parts are equal and hash alike, another reply isn't equal, and the assignment
        raises FrozenInstanceError
    """
    # Arrange
    pubsub, other_pubsub = PubSub(), PubSub()
    request, other_request = Request(reply=_Order), Request(reply=_Order)

    # Act / Assert
    assert pubsub == other_pubsub
    assert hash(pubsub) == hash(other_pubsub)
    assert request == other_request
    assert hash(request) == hash(other_request)
    assert request != Request(reply=_Invoice)
    assert len({pubsub, other_pubsub, request, other_request}) == 2
    with pytest.raises(FrozenInstanceError):
        request.reply = _Invoice  # pyright: ignore[reportAttributeAccessIssue]


def test_name_defaults_to_payload_type() -> None:
    """
    Pubsub given a payload should make a pub/sub event named after the payload's type.

    Given: The payload type _OrderPlaced
    When: pubsub is called with it, with and without a name
    Then: Each is an Event of that payload and PubSub, named after the type or as given
    """
    # Act
    placed = pubsub(_OrderPlaced)
    renamed = pubsub(_OrderPlaced, name="orders.placed")

    # Assert
    assert placed == Event("_OrderPlaced", _OrderPlaced, PubSub())
    assert renamed == Event("orders.placed", _OrderPlaced, PubSub())


def test_request_makes_an_event_with_or_without_a_reply() -> None:
    """
    Request given a payload should make a request event, replying None without a reply.

    Given: The payload type _OrderPlaced
    When: request is called with it, with a reply, without one, and with a name
    Then: Each is an Event of that payload, its pattern a Request of the reply or of None
    """
    # Act
    priced = request(_OrderPlaced, reply=_Order)
    archived = request(_OrderPlaced)
    renamed = request(_OrderPlaced, name="orders.price", reply=_Order)

    # Assert
    assert priced == Event("_OrderPlaced", _OrderPlaced, Request(reply=_Order))
    assert archived == Event("_OrderPlaced", _OrderPlaced, Request())
    assert renamed == Event("orders.price", _OrderPlaced, Request(reply=_Order))


def test_leaving_out_the_payload_makes_a_signal() -> None:
    """
    Pubsub and request without a payload should make a signal of the given name.

    Given: No payload, and a name
    When: pubsub and request are called with the name, and request with a reply too
    Then: Each is a Signal of that name and pattern
    """
    # Act
    tick = pubsub(name="tick")
    archive = request(name="archive")
    ping = request(name="ping", reply=_Order)

    # Assert
    assert tick == Signal("tick", PubSub())
    assert archive == Signal("archive", Request())
    assert ping == Signal("ping", Request(reply=_Order))


def test_signal_needs_a_name() -> None:
    """
    A signal made with no name should be refused, as it has no payload to be named after.

    Given: pubsub and request
    When: Each is called with neither a payload nor a name
    Then: TypeError is raised, asking for a name
    """
    # Arrange
    refusal = "a signal has no payload to be named after; give it a name="

    # Act / Assert
    with pytest.raises(TypeError, match=refusal):
        pubsub()  # pyright: ignore[reportCallIssue]
    with pytest.raises(TypeError, match=refusal):
        request()  # pyright: ignore[reportCallIssue]


def test_events_compare_by_name_payload_and_pattern() -> None:
    """
    Events built from the same name, payload and pattern should be equal and hash alike.

    Given: Two events from the same parts, and events differing in one part each
    When: They're compared and hashed
    Then: Same parts are equal and hash alike, and any different part isn't equal
    """
    # Arrange
    placed, other_placed = pubsub(_OrderPlaced), pubsub(_OrderPlaced)

    # Act / Assert
    assert placed == other_placed
    assert hash(placed) == hash(other_placed)
    assert placed != pubsub(_OrderPlaced, name="other")
    assert placed != pubsub(_Order, name="_OrderPlaced")
    assert placed != request(_OrderPlaced)


def test_signals_compare_by_name_and_pattern() -> None:
    """
    Signals built from the same name and pattern should be equal and hash alike.

    Given: Two signals from the same parts, and signals differing in one part each
    When: They're compared and hashed
    Then: Same parts are equal and hash alike, and any different part isn't equal
    """
    # Arrange
    tick, other_tick = pubsub(name="tick"), pubsub(name="tick")

    # Act / Assert
    assert tick == other_tick
    assert hash(tick) == hash(other_tick)
    assert tick != pubsub(name="tock")
    assert tick != request(name="tick")


def test_events_and_signals_are_frozen() -> None:
    """
    An event's and a signal's fields should not change once made.

    Given: An event and a signal
    When: Their names are assigned
    Then: FrozenInstanceError is raised for each
    """
    # Arrange
    placed = pubsub(_OrderPlaced)
    tick = pubsub(name="tick")

    # Act / Assert
    with pytest.raises(FrozenInstanceError):
        placed.name = "other"  # pyright: ignore[reportAttributeAccessIssue]
    with pytest.raises(FrozenInstanceError):
        tick.name = "other"  # pyright: ignore[reportAttributeAccessIssue]


def test_events_and_signals_print_as_made() -> None:
    """
    An event and a signal should print as the parts they were made from.

    Given: A transactional event of _OrderPlaced, and a signal
    When: Each is printed with repr
    Then: The event shows its name, payload type's name and pattern, and the signal its name
        and pattern
    """
    # Arrange
    placed = pubsub(_OrderPlaced, name="orders.placed", mode=Transactional())
    tick = pubsub(name="tick")

    # Act / Assert
    assert repr(placed) == "Event('orders.placed', _OrderPlaced, PubSub(mode=Transactional()))"
    assert repr(tick) == "Signal('tick', PubSub(mode=Immediate()))"


def test_takes_takes_a_payload() -> None:
    """
    Takes should take a payload of the event, and return nothing.

    Given: An event of _OrderPlaced
    When: takes is called with an _OrderPlaced
    Then: It returns None
    """
    # Act / Assert
    assert pubsub(_OrderPlaced).takes(_OrderPlaced()) is None


def test_modes_are_labelled_values() -> None:
    """
    Immediate and Transactional should be labelled by name and equal by value.

    Given: Each mode, twice
    When: Their labels are read and they're compared
    Then: Each reads its name and equals its own kind only
    """
    # Arrange
    immediate, other_immediate = Immediate(), Immediate()
    transactional, other_transactional = Transactional(), Transactional()

    # Act / Assert
    assert (immediate.label, transactional.label) == ("immediate", "transactional")
    assert immediate == other_immediate
    assert hash(immediate) == hash(other_immediate)
    assert transactional == other_transactional
    assert immediate != transactional


def test_pubsub_is_immediate_unless_given_a_mode() -> None:
    """
    PubSub should be immediate when made without a mode, and hold the mode it's given.

    Given: PubSub made without a mode, and with each mode
    When: Their modes are read and they're compared
    Then: Without one it's Immediate, and patterns of different modes aren't equal
    """
    # Arrange
    plain = PubSub()
    transactional = PubSub(Transactional())

    # Act / Assert
    assert plain.mode == Immediate()
    assert plain == PubSub(Immediate())
    assert transactional.mode == Transactional()
    assert plain != transactional


def test_pubsub_takes_a_users_own_mode() -> None:
    """
    PubSub should hold a mode of the user's own.

    Given: A user's own mode
    When: PubSub is made with it
    Then: It holds that mode
    """
    # Act / Assert
    assert PubSub(_Scheduled()).mode.label == "scheduled"


def test_a_request_is_immediate() -> None:
    """
    A request should always be delivered at once.

    Given: A request with and without a reply
    When: Their modes are read
    Then: Each is Immediate
    """
    # Act / Assert
    assert Request(reply=_Order).mode == Immediate()
    assert Request().mode == Immediate()


def test_pubsub_makes_an_event_or_signal_of_its_mode() -> None:
    """
    Pubsub given a mode should make an event or signal of a PubSub of that mode.

    Given: A payload type and a name
    When: pubsub is called with Transactional, with and without the payload
    Then: The event and the signal each hold a transactional PubSub
    """
    # Act
    placed = pubsub(_OrderPlaced, mode=Transactional())
    tick = pubsub(name="tick", mode=Transactional())

    # Assert
    assert placed == Event("_OrderPlaced", _OrderPlaced, PubSub(Transactional()))
    assert tick == Signal("tick", PubSub(Transactional()))


def test_the_package_exports_events_and_patterns() -> None:
    """
    The package should export the names every user of events needs.

    Given: The stratae.messaging package
    When: Its event and pattern names are read, then the observer and envelope names
    Then: Each is the one its module defines
    """
    # Arrange
    names = (
        "DeliveryMode",
        "Event",
        "Immediate",
        "PubSub",
        "Request",
        "Signal",
        "Transactional",
        "pubsub",
        "request",
    )

    # Act / Assert
    assert sorted(stratae.messaging.__all__) == sorted(
        (*names, "AsyncEvents", "Envelope", "EnvelopeFactory", "Events")
    )
    for name in names:
        assert getattr(stratae.messaging, name) is getattr(event, name)
    assert stratae.messaging.Events is observer.Events
    assert stratae.messaging.AsyncEvents is observer.AsyncEvents
    assert stratae.messaging.Envelope is envelope.Envelope
    assert stratae.messaging.EnvelopeFactory is envelope.EnvelopeFactory
