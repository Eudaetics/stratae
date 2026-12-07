"""
Unit tests for envelopes and the envelope factory.

This test suite verifies the following behaviors:

- A root envelope starts a chain named by its own message id, with no cause.
- A root given a correlation id joins that chain.
- A child keeps its parent's correlation id, and is caused by its parent.
- Opening with a cause makes a child of it, and with none makes a root.
- Every id comes from new_id and every timestamp from now.
"""

from datetime import UTC, datetime
from uuid import UUID

from stratae.messaging import Envelope, EnvelopeFactory

_WHEN = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)


def _counting() -> EnvelopeFactory:
    """Return a factory whose ids count up from 1, at a fixed time."""
    ids = iter(range(1, 100))
    return EnvelopeFactory(new_id=lambda: UUID(int=next(ids)), now=lambda: _WHEN)


def test_root_starts_a_chain() -> None:
    """
    A root envelope should start a new chain, caused by nothing.

    Given: The default factory
    When: Two roots are made
    Then: Each is its own chain, named by its message id, with no cause and a time in UTC
    """
    # Arrange
    factory = EnvelopeFactory()

    # Act
    first = factory.root()
    second = factory.root()

    # Assert
    assert first.correlation_id == first.message_id
    assert first.correlation_id != second.correlation_id
    assert first.causation_id is None
    assert first.timestamp.tzinfo is UTC


def test_root_joins_a_given_correlation_id() -> None:
    """
    A root given a correlation id should join that chain.

    Given: A correlation id from elsewhere
    When: A root is made with it
    Then: The root carries it, with a new message id and no cause
    """
    # Arrange
    chain = UUID(int=42)

    # Act
    root = _counting().root(chain)

    # Assert
    assert root == Envelope(UUID(int=1), chain, None, _WHEN)


def test_child_joins_its_parents_chain() -> None:
    """
    A child should keep its parent's correlation id, and be caused by its parent.

    Given: A root
    When: A child of it is made
    Then: The child has a new id, the root's correlation id, and the root's id as its cause
    """
    # Arrange
    factory = _counting()
    root = factory.root()

    # Act
    child = factory.child(root)

    # Assert
    assert child == Envelope(UUID(int=2), root.correlation_id, root.message_id, _WHEN)


def test_opening_is_a_child_or_a_root() -> None:
    """
    Opening should make a child of a cause, or a root when there's none.

    Given: A root to open from
    When: An envelope is opened with it as the cause, then with no cause
    Then: The first is its child and the second starts a new chain
    """
    # Arrange
    factory = _counting()
    cause = factory.root()

    # Act
    caused = factory.opening(cause)
    fresh = factory.opening(None)

    # Assert
    assert caused == Envelope(UUID(int=2), cause.correlation_id, cause.message_id, _WHEN)
    assert fresh == Envelope(UUID(int=3), UUID(int=3), None, _WHEN)


def test_ids_and_times_come_from_new_id_and_now() -> None:
    """
    Every id should come from new_id, and every timestamp from now.

    Given: A factory with counting ids and a fixed clock
    When: A root and a child are made
    Then: Their ids are the counted ones in order, and both are stamped with the clock's time
    """
    # Arrange
    factory = _counting()

    # Act
    root = factory.root()
    child = factory.child(root)

    # Assert
    assert root == Envelope(UUID(int=1), UUID(int=1), None, _WHEN)
    assert child == Envelope(UUID(int=2), UUID(int=1), UUID(int=1), _WHEN)
