"""
Tests for checked_callables: a tuple of callables, checked as it's given.

This test suite verifies the following behaviors:

- Callables given in any iterable come back as a tuple, in order.
- A lone callable or a string is refused with NotATupleError, which keeps the value and names it.
- An item that isn't callable is refused with NotCallableError, which keeps the item and names it.
- Both errors are TypeErrors.
"""

import pytest

from stratae.callables import NotATupleError, NotCallableError, checked_callables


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
