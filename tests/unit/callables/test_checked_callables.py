"""
Tests for checked_callables: a tuple of callables, checked as it's given.

This test suite verifies the following behaviors:

- Callables given in any iterable come back as a tuple, in order.
- A lone callable or a string is refused with NotATupleError, which keeps the value and names it.
- An item that isn't callable is refused with NotCallableError, which keeps the item and names it.
- Both errors are TypeErrors.
- Both errors survive pickle and copy with their value and message.
"""

import copy
import pickle
from collections.abc import Callable

import pytest

from stratae.callables import NotATupleError, NotCallableError, checked_callables


def _pickled[E: BaseException](error: E) -> E:
    """Pickle the error and load it back."""
    return pickle.loads(pickle.dumps(error))  # noqa: S301


def _audit() -> None:
    pass


def _log() -> None:
    pass


def test_callables_come_back_as_a_tuple() -> None:
    """
    Callables in any iterable should come back as a tuple, in order.

    Given: Two functions in a list
    When: They're checked
    Then: They come back as a tuple, in the order given
    """
    # Act / Assert
    assert checked_callables([_audit, _log]) == (_audit, _log)


@pytest.mark.parametrize("value", [_audit, "audit"], ids=["callable", "string"])
def test_a_lone_callable_or_a_string_is_refused(value: object) -> None:
    """
    A lone callable or a string should be refused, keeping the value.

    Given: A function, or a string, where a tuple is expected
    When: It's checked
    Then: NotATupleError keeps the value and names it
    """
    # Act
    with pytest.raises(NotATupleError) as caught:
        checked_callables(value)  # pyright: ignore[reportArgumentType]

    # Assert
    assert caught.value.value is value
    assert str(caught.value) == f"expected a tuple of callables, not {value!r}"


def test_an_item_that_isnt_callable_is_refused() -> None:
    """
    An item that isn't callable should be refused, keeping the item.

    Given: A tuple holding a function and an int
    When: It's checked
    Then: NotCallableError keeps the int and names it
    """
    # Act
    with pytest.raises(NotCallableError) as caught:
        checked_callables((_audit, 42))

    # Assert
    assert caught.value.item == 42
    assert str(caught.value) == "42 isn't callable"


def test_both_errors_are_type_errors() -> None:
    """
    Both refusals should be TypeErrors.

    Given: NotATupleError and NotCallableError
    When: Their bases are checked
    Then: Each is a TypeError
    """
    # Act / Assert
    assert issubclass(NotATupleError, TypeError)
    assert issubclass(NotCallableError, TypeError)


@pytest.mark.parametrize(
    "rebuild",
    [_pickled, copy.copy],
    ids=["pickle", "copy"],
)
def test_both_errors_survive_pickle_and_copy(rebuild: Callable[[TypeError], TypeError]) -> None:
    """
    Both refusals should come back with the same value and message.

    Given: A NotATupleError refusing a function, and a NotCallableError refusing an int
    When: Each is pickled and unpickled, or copied
    Then: Each comes back with the same value and the same message
    """
    # Arrange
    not_a_tuple = NotATupleError(_audit)
    not_callable = NotCallableError(42)

    # Act
    tuple_again = rebuild(not_a_tuple)
    callable_again = rebuild(not_callable)

    # Assert
    assert isinstance(tuple_again, NotATupleError)
    assert tuple_again.value is _audit
    assert str(tuple_again) == str(not_a_tuple)
    assert isinstance(callable_again, NotCallableError)
    assert callable_again.item == 42
    assert str(callable_again) == str(not_callable)
