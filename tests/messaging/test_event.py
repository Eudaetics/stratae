"""
Unit tests for pattern values, PubSub and Request.

This test suite verifies the following behaviors:

- A request emits its reply, a command emits None, and pub/sub emits None.
- A request answers and pub/sub doesn't, and neither is local only.
- returned takes what an attached function returns.
- Patterns are equal and hash alike when built from the same parts.
- Patterns are frozen.
- Each pattern meets the Pattern protocol under strict pyright.
"""

from dataclasses import FrozenInstanceError
from types import NoneType

import pytest

from stratae.messaging.event import Pattern, PubSub, Request


class _Order:
    """A reply type."""


class _Invoice:
    """Another reply type."""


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


def test_command_emits_none() -> None:
    """
    A request made without a reply should be a command, emitting None.

    Given: A request with no reply
    When: Its emits is read
    Then: It's NoneType, and it equals a request replying NoneType
    """
    # Act / Assert
    assert Request().emits is NoneType
    assert Request() == Request(reply=NoneType)


def test_pubsub_emits_none() -> None:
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


def test_patterns_are_equal_and_hash_by_value() -> None:
    """
    Patterns built from the same parts should be equal and hash alike.

    Given: Two of each pattern, and a request of another reply
    When: They're compared, hashed and put in a set
    Then: Same parts are equal and hash alike, and another reply isn't equal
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


def test_patterns_are_frozen() -> None:
    """
    A pattern's fields should not change once made.

    Given: A request replying _Order
    When: Its reply is assigned
    Then: FrozenInstanceError is raised
    """
    # Arrange
    request = Request(reply=_Order)

    # Act / Assert
    with pytest.raises(FrozenInstanceError):
        request.reply = _Invoice  # pyright: ignore[reportAttributeAccessIssue]


def test_patterns_meet_the_protocol() -> None:
    """
    Each pattern should meet Pattern, typed by what it emits and takes.

    Given: A PubSub, a request replying _Order, and a command
    When: Each is assigned to a Pattern of its emits and result
    Then: Strict pyright accepts them, and each emits what it says
    """
    # Arrange
    pubsub: Pattern[None, None] = PubSub()
    request: Pattern[_Order, _Order] = Request(reply=_Order)
    command: Pattern[None, None] = Request()

    # Act / Assert
    assert (pubsub.emits, request.emits, command.emits) == (NoneType, _Order, NoneType)
