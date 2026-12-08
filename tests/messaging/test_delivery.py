"""
Unit tests for the local delivery.

This test suite verifies the following behaviors:

- Local prepares the payload it's given, and sends it to its function, returning the result.
- Two Locals of one function are equal and hash alike, and of two functions differ.
"""

from stratae.messaging.delivery import Local


class _Order:
    """A payload."""


def test_local_sends_what_it_prepared_to_its_function() -> None:
    """
    Local should prepare the payload, and send it to its function.

    Given: A Local of a function recording what it's given
    When: A payload is prepared, then sent
    Then: The function is given the payload, and its result is returned
    """
    # Arrange
    given: list[_Order] = []

    def record(order: _Order) -> int:
        given.append(order)
        return len(given)

    local = Local(record)
    order = _Order()

    # Act
    prepared = local.prepare(order)
    result = local.send(prepared)

    # Assert
    assert prepared is order
    assert given == [order]
    assert result == 1


def test_local_deliveries_compare_by_function() -> None:
    """
    Locals should be equal, and hash alike, when made from one function.

    Given: Two functions
    When: A Local is made twice of the first, and once of the second
    Then: The two of the first are equal and hash alike, and differ from the second
    """

    # Arrange
    def first(_order: _Order) -> None: ...

    def second(_order: _Order) -> None: ...

    # Act / Assert
    assert Local(first) == Local(first)
    assert hash(Local(first)) == hash(Local(first))
    assert Local(first) != Local(second)
